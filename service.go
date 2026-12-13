// Package subscriptions provides recurring & lifetime SaaS plan resolution, outage grace periods,
// checkout reservation lifecycles, shared-organization customer sync, atomic multi-window account
// quotas, and Laravel entitlement & quota middleware.
package subscriptions

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	laravel "go.laravel.com"
)

type checkoutIdempotencyCtxKey struct{}

func withCheckoutIdempotencyKey(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, checkoutIdempotencyCtxKey{}, key)
}

// CheckoutIdempotencyKey returns the per-reservation idempotency key attached to ctx
// inside ReserveCheckout / ReserveCheckoutAt creation callbacks.
func CheckoutIdempotencyKey(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	key, ok := ctx.Value(checkoutIdempotencyCtxKey{}).(string)
	return key, ok && key != ""
}

const (
	maxSyncErrorChars    = 300
	maxOptimisticRetries = 3
)

// PlanGateway abstracts external billing provider reads (e.g. Polar / Stripe).
type PlanGateway interface {
	ActiveSubscriptions(ctx context.Context, userID string) ([]PlanSubscription, error)
	Subscription(ctx context.Context, subscriptionID string) (*PlanSubscription, error)
	Checkout(ctx context.Context, checkoutID string) (*PlanCheckout, error)
	RecoverCheckout(ctx context.Context, userID string, pendingSinceSecs int64) (*PlanCheckout, error)
}

// CreatedCheckout is returned by the provider creation callback in ReserveCheckout.
type CreatedCheckout struct {
	ID        string
	URL       string
	ExpiresAt int64
}

// CheckoutCreateErrKind distinguishes authoritative 4xx rejections (safe to release reservation)
// from ambiguous network/5xx errors (reservation must stay pending until reconciled).
type CheckoutCreateErrKind int

const (
	CheckoutErrRejected CheckoutCreateErrKind = iota
	CheckoutErrUncertain
)

// CheckoutCreateError is returned by the checkout factory passed to ReserveCheckout.
type CheckoutCreateError struct {
	Kind   CheckoutCreateErrKind
	Reason string
}

func (e *CheckoutCreateError) Error() string { return e.Reason }

// CheckoutReservationResult is returned by ReserveCheckout.
type CheckoutReservationResult struct {
	URL    string `json:"url"`
	Reused bool   `json:"reused"`
}

// RefreshReport summarizes a RefreshDuePlans reconciliation batch.
type RefreshReport struct {
	Synced   int `json:"synced"`
	Failed   int `json:"failed"`
	Deferred int `json:"deferred"`
}

type userLockEntry struct {
	mu   sync.Mutex
	refs int
}

type userLockMap struct {
	mu    sync.Mutex
	locks map[string]*userLockEntry
}

func newUserLockMap() *userLockMap {
	return &userLockMap{locks: make(map[string]*userLockEntry)}
}

func (u *userLockMap) lock(userID string) func() {
	u.mu.Lock()
	entry, ok := u.locks[userID]
	if !ok {
		entry = &userLockEntry{}
		u.locks[userID] = entry
	}
	entry.refs++
	u.mu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		u.mu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(u.locks, userID)
		}
		u.mu.Unlock()
	}
}

// Service is the Laravel package & service managing entitlements, checkouts, and account quotas.
type Service struct {
	configure []func(*Config)

	mu             sync.RWMutex
	cfg            Config
	catalog        *PlanCatalog
	timings        StateMachineTimings
	store          Store
	userLocks      *userLockMap
	nowFn          func() time.Time
	reservationSeq atomic.Uint64
}

// New creates a new subscriptions Laravel package.
func New(configure ...func(*Config)) *Service {
	return &Service{configure: configure}
}

// NewService creates a standalone validated Service without booting a Laravel application.
func NewService(cfg Config) (*Service, error) {
	s := &Service{}
	if err := s.init(cfg); err != nil {
		return nil, err
	}
	return s, nil
}

// Register installs the subscriptions service into a Laravel application.
func (s *Service) Register(app *laravel.Registrar) error {
	env := app.Env()
	cfg := DefaultConfig()
	cfg.FreePlan = env.String("SUBSCRIPTIONS_FREE_PLAN", DefaultFreePlanSlug)
	cfg.GracePeriodSecs = int64(env.Int("SUBSCRIPTIONS_GRACE_PERIOD_SECS", int(DefaultGracePeriodSecs)))
	cfg.SyncIntervalSecs = int64(env.Int("SUBSCRIPTIONS_SYNC_INTERVAL_SECS", int(DefaultSyncIntervalSecs)))
	cfg.MaxSyncBackoffSecs = int64(env.Int("SUBSCRIPTIONS_MAX_SYNC_BACKOFF_SECS", int(DefaultMaxSyncBackoffSecs)))
	cfg.StaleSyncSecs = int64(env.Int("SUBSCRIPTIONS_STALE_SYNC_SECS", int(DefaultStaleSyncSecs)))
	cfg.CheckoutReservationTTLSecs = int64(env.Int("SUBSCRIPTIONS_CHECKOUT_RESERVATION_TTL_SECS", int(DefaultCheckoutReserveTTL)))
	cfg.CheckoutStaleSecs = int64(env.Int("SUBSCRIPTIONS_CHECKOUT_STALE_SECS", int(DefaultCheckoutStaleSecs)))
	cfg.BillingMinuteLimit = int64(env.Int("SUBSCRIPTIONS_BILLING_MINUTE_LIMIT", int(DefaultBillingMinuteLimit)))
	cfg.FreeMinuteLimit = int64(env.Int("SUBSCRIPTIONS_FREE_MINUTE_LIMIT", int(DefaultFreeMinuteLimit)))
	cfg.FreeDayLimit = int64(env.Int("SUBSCRIPTIONS_FREE_DAY_LIMIT", int(DefaultFreeDayLimit)))
	cfg.ProProductID = env.String("SUBSCRIPTIONS_PRO_PRODUCT_ID", "")
	cfg.ProMonthlyCents = int64(env.Int("SUBSCRIPTIONS_PRO_MONTHLY_CENTS", int(DefaultProMonthlyCents)))
	cfg.ProMinuteLimit = int64(env.Int("SUBSCRIPTIONS_PRO_MINUTE_LIMIT", int(DefaultProMinuteLimit)))
	cfg.ProDayLimit = int64(env.Int("SUBSCRIPTIONS_PRO_DAY_LIMIT", int(DefaultProDayLimit)))
	cfg.LifetimeProductID = env.String("SUBSCRIPTIONS_LIFETIME_PRODUCT_ID", "")
	cfg.LifetimePriceCents = int64(env.Int("SUBSCRIPTIONS_LIFETIME_PRICE_CENTS", int(DefaultLifetimeCents)))
	cfg.LifetimeMinuteLimit = int64(env.Int("SUBSCRIPTIONS_LIFETIME_MINUTE_LIMIT", int(DefaultLifetimeMinuteLimit)))
	cfg.LifetimeDayLimit = int64(env.Int("SUBSCRIPTIONS_LIFETIME_DAY_LIMIT", int(DefaultLifetimeDayLimit)))
	cfg.EnterpriseProductID = env.String("SUBSCRIPTIONS_ENTERPRISE_PRODUCT_ID", "")
	cfg.EnterpriseMonthlyCents = int64(env.Int("SUBSCRIPTIONS_ENTERPRISE_MONTHLY_CENTS", int(DefaultEnterpriseCents)))
	cfg.EnterpriseMinuteLimit = int64(env.Int("SUBSCRIPTIONS_ENTERPRISE_MINUTE_LIMIT", int(DefaultEnterpriseMinuteLim)))
	cfg.EnterpriseDayLimit = int64(env.Int("SUBSCRIPTIONS_ENTERPRISE_DAY_LIMIT", int(DefaultEnterpriseDayLim)))

	for _, fn := range s.configure {
		if fn != nil {
			fn(&cfg)
		}
	}

	appEnv := strings.ToLower(strings.TrimSpace(env.String("APP_ENV", "")))
	if (appEnv == "production" || appEnv == "prod") && !cfg.AllowMemoryStoreInProduction {
		if cfg.Store == nil {
			return wrapError(ErrInvalidConfig, "production requires an explicit durable Store", nil)
		}
		if _, isMem := cfg.Store.(*MemoryStore); isMem {
			return wrapError(ErrInvalidConfig, "production requires a durable Store (MemoryStore is non-durable)", nil)
		}
	}

	if err := s.init(cfg); err != nil {
		return err
	}
	app.Services(s)
	return nil
}

// From returns the subscriptions Service installed in ctx's Laravel application.
func From(ctx context.Context) *Service {
	return laravel.ServicesOf[*Service](ctx)
}

func (s *Service) init(cfg Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	if cfg.RequireDurableStore && !cfg.AllowMemoryStoreInProduction {
		if cfg.Store == nil {
			return wrapError(ErrInvalidConfig, "durable Store is required", nil)
		}
		if _, isMem := cfg.Store.(*MemoryStore); isMem {
			return wrapError(ErrInvalidConfig, "durable Store is required (MemoryStore is non-durable)", nil)
		}
	}
	catalog := cfg.Catalog
	if catalog == nil {
		catalog = CatalogFromConfig(&cfg)
	}
	store := cfg.Store
	if store == nil {
		store = NewMemoryStore()
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	s.mu.Lock()
	s.cfg = cfg
	s.catalog = catalog
	s.timings = cfg.Timings()
	s.store = store
	if s.userLocks == nil {
		s.userLocks = newUserLockMap()
	}
	s.nowFn = nowFn
	s.mu.Unlock()
	return nil
}

func (s *Service) Config() Config {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg
}

func (s *Service) Catalog() *PlanCatalog {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.catalog
}

func (s *Service) Timings() StateMachineTimings {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.timings
}

func (s *Service) nowSecs() int64 {
	s.mu.RLock()
	fn := s.nowFn
	s.mu.RUnlock()
	return fn().Unix()
}

// GetEntitlement returns the stored PlanEntitlementRecord for userID, if any.
func (s *Service) GetEntitlement(ctx context.Context, userID string) (*PlanEntitlementRecord, error) {
	uid, err := validateOwnerID(userID)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	store := s.store
	s.mu.RUnlock()
	rec, err := store.GetEntitlement(ctx, uid)
	if err != nil {
		return nil, wrapError(ErrStorage, "", err)
	}
	return rec, nil
}

// ActiveEntitlement resolves the user's current EntitlementState along with the stored record.
func (s *Service) ActiveEntitlement(ctx context.Context, userID string) (EntitlementState, *PlanEntitlementRecord, error) {
	return s.ActiveEntitlementAt(ctx, userID, s.nowSecs())
}

// ActiveEntitlementAt resolves the user's EntitlementState at an explicit unix timestamp.
func (s *Service) ActiveEntitlementAt(ctx context.Context, userID string, nowSecs int64) (EntitlementState, *PlanEntitlementRecord, error) {
	rec, err := s.GetEntitlement(ctx, userID)
	if err != nil {
		return EntitlementState{}, nil, err
	}
	state := EvaluateEntitlement(rec, s.Catalog(), nowSecs)
	return state, rec, nil
}

// IsUserSyncStale reports whether userID's entitlement sync is stale at nowSecs.
func (s *Service) IsUserSyncStale(ctx context.Context, userID string, nowSecs int64) (bool, error) {
	rec, err := s.GetEntitlement(ctx, userID)
	if err != nil {
		return false, err
	}
	return IsSyncStale(rec, nowSecs, s.Timings().StaleSyncSecs), nil
}

// UpsertEntitlement writes an entitlement record directly (for admin overrides, backfills, or tests).
func (s *Service) UpsertEntitlement(ctx context.Context, record PlanEntitlementRecord) error {
	if _, err := validateOwnerID(record.UserID); err != nil {
		return err
	}
	s.mu.RLock()
	store := s.store
	s.mu.RUnlock()
	if err := store.UpsertEntitlement(ctx, record); err != nil {
		return wrapError(ErrStorage, "", err)
	}
	return nil
}

// ApplyPatch atomically applies an EntitlementPatch to userID.
func (s *Service) ApplyPatch(ctx context.Context, userID string, patch EntitlementPatch) (*PlanEntitlementRecord, error) {
	uid, err := validateOwnerID(userID)
	if err != nil {
		return nil, err
	}
	unlock := s.userLocks.lock(uid)
	defer unlock()

	s.mu.RLock()
	store := s.store
	freeSlug := s.catalog.FreeSlug()
	s.mu.RUnlock()

	updated, err := store.UpdateEntitlement(ctx, uid, func(current *PlanEntitlementRecord) (*PlanEntitlementRecord, error) {
		var base PlanEntitlementRecord
		if current != nil {
			base = *current
		} else {
			base = NewPlanRecord(uid, freeSlug)
		}
		res := base.ApplyPatch(patch)
		return &res, nil
	})
	if err != nil {
		return nil, wrapError(ErrStorage, "", err)
	}
	return updated, nil
}

// RecordSyncFailure records a provider sync failure with exponential backoff without revoking paid access.
func (s *Service) RecordSyncFailure(ctx context.Context, userID, message string, nowSecs int64) error {
	uid, err := validateOwnerID(userID)
	if err != nil {
		return err
	}
	return s.recordSyncFailure(ctx, uid, nil, false, message, nowSecs)
}

func (s *Service) recordSyncFailureIfBasis(ctx context.Context, uid string, previous *PlanEntitlementRecord, message string, nowSecs int64) error {
	return s.recordSyncFailure(ctx, uid, previous, true, message, nowSecs)
}

func (s *Service) recordSyncFailure(ctx context.Context, uid string, expected *PlanEntitlementRecord, checkBasis bool, message string, nowSecs int64) error {
	sanitized := sanitizeSyncError(message)
	timings := s.Timings()

	unlock := s.userLocks.lock(uid)
	defer unlock()

	s.mu.RLock()
	store := s.store
	s.mu.RUnlock()

	_, err := store.UpdateEntitlement(ctx, uid, func(current *PlanEntitlementRecord) (*PlanEntitlementRecord, error) {
		if current == nil {
			return nil, nil
		}
		if checkBasis && !sameBasis(expected, current) {
			return nil, nil
		}
		effectiveNow := nowSecs
		if current.SyncedAt != nil && *current.SyncedAt > effectiveNow {
			effectiveNow = *current.SyncedAt
		}
		next := cloneRecord(*current)
		failures := next.SyncFailures + 1
		delay := SyncBackoffSecs(failures, timings.SyncIntervalSecs, timings.MaxSyncBackoffSecs)
		next.SyncFailures = failures
		failedAt := effectiveNow
		nextSync := saturatingAdd(effectiveNow, delay)
		next.SyncFailedAt = &failedAt
		next.SyncError = sanitized
		next.NextSyncAt = &nextSync
		return &next, nil
	})
	if err != nil {
		return wrapError(ErrStorage, "", err)
	}
	return nil
}

// SyncPlan reads provider state outside any store lock and applies NextEntitlementPatch atomically.
func (s *Service) SyncPlan(ctx context.Context, userID string, gateway PlanGateway) (*PlanEntitlementRecord, error) {
	return s.SyncPlanAt(ctx, userID, gateway, s.nowSecs())
}

// SyncPlanAt is the deterministic-clock variant of SyncPlan.
func (s *Service) SyncPlanAt(ctx context.Context, userID string, gateway PlanGateway, nowSecs int64) (*PlanEntitlementRecord, error) {
	uid, err := validateOwnerID(userID)
	if err != nil {
		return nil, err
	}
	if gateway == nil {
		return nil, wrapError(ErrInvalidInput, "plan gateway is required", nil)
	}
	s.mu.RLock()
	store := s.store
	catalog := s.catalog
	timings := s.timings
	s.mu.RUnlock()

	for range maxOptimisticRetries {
		previous, err := store.GetEntitlement(ctx, uid)
		if err != nil {
			return nil, wrapError(ErrStorage, "", err)
		}
		effectiveNow := nowSecs
		if previous != nil && previous.SyncedAt != nil && *previous.SyncedAt > effectiveNow {
			effectiveNow = *previous.SyncedAt
		}
		observed, err := observeGateway(ctx, gateway, uid, previous)
		if err != nil {
			if ctx.Err() == nil {
				if recErr := s.recordSyncFailureIfBasis(ctx, uid, previous, err.Error(), effectiveNow); recErr != nil {
					return nil, wrapError(ErrProviderError, "", errors.Join(err, recErr))
				}
			}
			return nil, wrapError(ErrProviderError, "", err)
		}

		unlock := s.userLocks.lock(uid)
		var retryNeeded bool
		var finalRec *PlanEntitlementRecord

		updated, err := store.UpdateEntitlement(ctx, uid, func(current *PlanEntitlementRecord) (*PlanEntitlementRecord, error) {
			if !sameBasis(previous, current) {
				retryNeeded = true
				return nil, nil
			}
			patchNow := effectiveNow
			if current != nil && current.SyncedAt != nil && *current.SyncedAt > patchNow {
				patchNow = *current.SyncedAt
			}
			patch := NextEntitlementPatch(current, observed, catalog, timings, patchNow)
			if patch == nil {
				finalRec = current
				return nil, nil
			}
			var base PlanEntitlementRecord
			if current != nil {
				base = *current
			} else {
				base = NewPlanRecord(uid, catalog.FreeSlug())
			}
			next := base.ApplyPatch(*patch)
			finalRec = &next
			return &next, nil
		})
		unlock()

		if err != nil {
			return nil, wrapError(ErrStorage, "", err)
		}
		if !retryNeeded {
			if updated != nil {
				return updated, nil
			}
			return finalRec, nil
		}
	}

	return nil, ErrSyncConflict
}

// RefreshDuePlans reconciles due accounts concurrently within budget.
func (s *Service) RefreshDuePlans(ctx context.Context, gateway PlanGateway, limit, concurrency int, budget time.Duration) (RefreshReport, error) {
	return s.RefreshDuePlansAt(ctx, gateway, limit, concurrency, budget, s.nowSecs())
}

// RefreshDuePlansAt is the deterministic-clock variant of RefreshDuePlans.
func (s *Service) RefreshDuePlansAt(ctx context.Context, gateway PlanGateway, limit, concurrency int, budget time.Duration, nowSecs int64) (RefreshReport, error) {
	if gateway == nil {
		return RefreshReport{}, wrapError(ErrInvalidInput, "plan gateway is required", nil)
	}
	if limit < 1 {
		limit = 1
	}
	if limit > 1000 {
		limit = 1000
	}
	if concurrency < 1 {
		concurrency = 1
	}
	if concurrency > 32 {
		concurrency = 32
	}

	runCtx := ctx
	var cancel context.CancelFunc
	if budget > 0 {
		runCtx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}

	s.mu.RLock()
	store := s.store
	s.mu.RUnlock()

	userIDs, err := store.ListDueUserIDs(runCtx, nowSecs, limit)
	if err != nil {
		return RefreshReport{}, wrapError(ErrStorage, "", err)
	}
	if len(userIDs) == 0 {
		return RefreshReport{}, nil
	}

	jobs := make(chan string, len(userIDs))
	for _, uid := range userIDs {
		jobs <- uid
	}
	close(jobs)

	var synced, failed atomic.Int64
	var wg sync.WaitGroup
	workers := min(concurrency, len(userIDs))
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for uid := range jobs {
				if runCtx.Err() != nil {
					return
				}
				if _, err := s.SyncPlanAt(runCtx, uid, gateway, nowSecs); err != nil {
					if errors.Is(err, ErrSyncConflict) || (runCtx.Err() != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled))) {
						continue
					}
					failed.Add(1)
				} else {
					synced.Add(1)
				}
			}
		}()
	}
	wg.Wait()

	sc := int(synced.Load())
	fc := int(failed.Load())
	deferred := len(userIDs) - sc - fc
	if deferred < 0 {
		deferred = 0
	}
	return RefreshReport{Synced: sc, Failed: fc, Deferred: deferred}, nil
}

// ReserveCheckout atomically transitions checkout state (None -> Reserved -> Open) before calling
// the external billing provider, preventing duplicate concurrent checkouts.
func (s *Service) ReserveCheckout(
	ctx context.Context,
	userID, planSlug string,
	create func(ctx context.Context) (CreatedCheckout, error),
) (CheckoutReservationResult, error) {
	return s.ReserveCheckoutAt(ctx, userID, planSlug, s.nowSecs(), create)
}

// ReserveCheckoutAt is the deterministic-clock variant of ReserveCheckout.
func (s *Service) ReserveCheckoutAt(
	ctx context.Context,
	userID, planSlug string,
	nowSecs int64,
	create func(ctx context.Context) (CreatedCheckout, error),
) (CheckoutReservationResult, error) {
	uid, err := validateOwnerID(userID)
	if err != nil {
		return CheckoutReservationResult{}, err
	}
	slug := strings.TrimSpace(planSlug)
	s.mu.RLock()
	catalog := s.catalog
	store := s.store
	s.mu.RUnlock()

	if !catalog.IsPaidTier(slug) {
		return CheckoutReservationResult{}, wrapError(ErrPlanNotConfigured, slug, nil)
	}

	// Phase 1: Atomically check/reuse/reserve.
	var reusedURL string
	resID := strconv.FormatUint(s.reservationSeq.Add(1), 10)
	unlock := s.userLocks.lock(uid)
	_, err = store.UpdateEntitlement(ctx, uid, func(current *PlanEntitlementRecord) (*PlanEntitlementRecord, error) {
		if current != nil {
			if EvaluateEntitlement(current, catalog, nowSecs).Kind != StateFree {
				return nil, ErrAlreadySubscribed
			}
			if current.SubscriptionID != "" {
				return nil, ErrAlreadySubscribed
			}
			if current.CheckoutURL != "" && current.CheckoutExpiresAt != nil && *current.CheckoutExpiresAt > nowSecs {
				if current.CheckoutPlan != slug {
					return nil, ErrCheckoutPlanConflict
				}
				reusedURL = current.CheckoutURL
				return nil, nil
			}
			if current.CheckoutPendingAt != nil {
				return nil, ErrCheckoutPendingVerification
			}
		}
		tier, ok := catalog.Tier(slug)
		if !ok || strings.TrimSpace(tier.ProductID) == "" {
			return nil, wrapError(ErrPlanNotConfigured, slug, nil)
		}
		if create == nil {
			return nil, wrapError(ErrInvalidInput, "checkout create callback is required", nil)
		}
		var next PlanEntitlementRecord
		if current != nil {
			next = cloneRecord(*current)
		} else {
			next = NewPlanRecord(uid, catalog.FreeSlug())
		}
		pendingAt := nowSecs
		next.CheckoutPendingAt = &pendingAt
		next.CheckoutPlan = slug
		next.CheckoutID = ""
		next.CheckoutURL = ""
		next.CheckoutExpiresAt = nil
		next.CheckoutReservationID = resID
		return &next, nil
	})
	unlock()

	if err != nil {
		return CheckoutReservationResult{}, err
	}
	if reusedURL != "" {
		return CheckoutReservationResult{URL: reusedURL, Reused: true}, nil
	}

	matchesReservation := func(current *PlanEntitlementRecord) bool {
		if current == nil || current.SubscriptionID != "" || current.CheckoutID != "" {
			return false
		}
		if current.CheckoutPendingAt == nil || *current.CheckoutPendingAt != nowSecs || current.CheckoutPlan != slug {
			return false
		}
		if current.CheckoutReservationID != "" && current.CheckoutReservationID != resID {
			return false
		}
		return true
	}

	// Phase 2: Invoke provider outside any lock with a per-reservation idempotency key.
	createCtx := withCheckoutIdempotencyKey(ctx, "sub_co_"+uid+"_"+slug+"_"+resID)
	created, err := create(createCtx)
	if err != nil {
		var coErr *CheckoutCreateError
		if errors.As(err, &coErr) && coErr.Kind == CheckoutErrRejected {
			// Authoritative rejection -> release only our own pending reservation using a detached bounded context.
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			unlock2 := s.userLocks.lock(uid)
			_, cleanupErr := store.UpdateEntitlement(cleanupCtx, uid, func(current *PlanEntitlementRecord) (*PlanEntitlementRecord, error) {
				if matchesReservation(current) {
					next := cloneRecord(*current)
					next.CheckoutPendingAt = nil
					next.CheckoutPlan = ""
					next.CheckoutReservationID = ""
					return &next, nil
				}
				return nil, nil
			})
			unlock2()
			rejErr := wrapError(ErrCheckoutRejected, coErr.Reason, err)
			if cleanupErr != nil {
				return CheckoutReservationResult{}, wrapError(ErrStorage, "failed to release rejected checkout reservation", errors.Join(rejErr, cleanupErr))
			}
			return CheckoutReservationResult{}, rejErr
		}
		// Uncertain error -> preserve CheckoutPendingAt for recovery sync without leaking raw provider error details.
		return CheckoutReservationResult{}, wrapError(ErrCheckoutUncertain, "", err)
	}

	created.ID = strings.TrimSpace(created.ID)
	created.URL = strings.TrimSpace(created.URL)
	if created.ID == "" || created.URL == "" || created.ExpiresAt <= nowSecs {
		// Malformed provider success -> keep reservation pending for recovery instead of persisting an unusable session.
		return CheckoutReservationResult{}, wrapError(ErrCheckoutUncertain, "provider returned malformed checkout session", nil)
	}

	// Phase 3: Transition Reserved -> Open only if our reservation is still active.
	var superseded bool
	unlock3 := s.userLocks.lock(uid)
	_, err = store.UpdateEntitlement(ctx, uid, func(current *PlanEntitlementRecord) (*PlanEntitlementRecord, error) {
		if !matchesReservation(current) {
			superseded = true
			return nil, nil
		}
		next := cloneRecord(*current)
		next.CheckoutID = created.ID
		next.CheckoutURL = created.URL
		exp := created.ExpiresAt
		next.CheckoutExpiresAt = &exp
		next.CheckoutReservationID = ""
		return &next, nil
	})
	unlock3()
	if err != nil {
		return CheckoutReservationResult{}, wrapError(ErrStorage, "", err)
	}
	if superseded {
		s.mu.RLock()
		cancelCheckout := s.cfg.CancelCheckout
		s.mu.RUnlock()

		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()

		var cancelErr error
		canceled := false
		if cancelCheckout != nil {
			cancelErr = cancelCheckout(cleanupCtx, created)
			canceled = cancelErr == nil
		}
		if !canceled {
			// Durably record the superseded checkout ID for reconciliation so it is never silently discarded.
			unlock4 := s.userLocks.lock(uid)
			_, _ = store.UpdateEntitlement(cleanupCtx, uid, func(current *PlanEntitlementRecord) (*PlanEntitlementRecord, error) {
				var next PlanEntitlementRecord
				if current != nil {
					next = cloneRecord(*current)
				} else {
					next = NewPlanRecord(uid, catalog.FreeSlug())
				}
				if !slices.Contains(next.OrphanedCheckoutIDs, created.ID) {
					next.OrphanedCheckoutIDs = append(next.OrphanedCheckoutIDs, created.ID)
				}
				if next.NextSyncAt == nil || *next.NextSyncAt > nowSecs {
					t := nowSecs
					next.NextSyncAt = &t
				}
				return &next, nil
			})
			unlock4()
		}
		if cancelErr != nil {
			return CheckoutReservationResult{}, wrapError(ErrCheckoutPendingVerification, "superseded checkout cancellation failed", cancelErr)
		}
		return CheckoutReservationResult{}, ErrCheckoutPendingVerification
	}

	return CheckoutReservationResult{URL: created.URL, Reused: false}, nil
}

// ConsumeRequestLimit enforces account-wide quotas for ownerID and bucket.
func (s *Service) ConsumeRequestLimit(ctx context.Context, ownerID string, bucket RequestBucket) (AccountLimitOutcome, error) {
	return s.ConsumeRequestLimitAt(ctx, ownerID, bucket, s.nowSecs())
}

// ConsumeRequestLimitAt is the deterministic-clock variant of ConsumeRequestLimit.
func (s *Service) ConsumeRequestLimitAt(ctx context.Context, ownerID string, bucket RequestBucket, nowSecs int64) (AccountLimitOutcome, error) {
	oid, err := validateOwnerID(ownerID)
	if err != nil {
		return AccountLimitOutcome{}, err
	}
	s.mu.RLock()
	store := s.store
	catalog := s.catalog
	billingLimit := s.cfg.BillingMinuteLimit
	s.mu.RUnlock()

	switch bucket.Kind {
	case BucketBilling:
		windows, err := store.ConsumeWindows(ctx, oid, nowSecs, []WindowRequest{
			{WindowKind: WindowKindBillingMinute, DurationSecs: MinuteWindowSecs, MaxRequests: billingLimit},
		})
		if err != nil {
			return AccountLimitOutcome{}, err
		}
		return AccountLimitOutcome{Plan: "billing", Windows: windows}, nil

	case BucketCustom:
		kind, err := validateWindowKind(bucket.WindowKind)
		if err != nil {
			return AccountLimitOutcome{}, err
		}
		windows, err := store.ConsumeWindows(ctx, oid, nowSecs, []WindowRequest{
			{WindowKind: kind, DurationSecs: bucket.DurationSecs, MaxRequests: bucket.MaxRequests},
		})
		if err != nil {
			return AccountLimitOutcome{}, err
		}
		return AccountLimitOutcome{Plan: "custom", Windows: windows}, nil

	default:
		return store.ConsumeDataLimit(ctx, oid, catalog, nowSecs)
	}
}

// ConsumeWindow atomically consumes 1 request from a single named fixed window.
func (s *Service) ConsumeWindow(ctx context.Context, ownerID, windowKind string, durationSecs, maxRequests, nowSecs int64) (WindowLimitOutcome, error) {
	oid, err := validateOwnerID(ownerID)
	if err != nil {
		return WindowLimitOutcome{}, err
	}
	kind, err := validateWindowKind(windowKind)
	if err != nil {
		return WindowLimitOutcome{}, err
	}
	s.mu.RLock()
	store := s.store
	s.mu.RUnlock()

	outcomes, err := store.ConsumeWindows(ctx, oid, nowSecs, []WindowRequest{
		{WindowKind: kind, DurationSecs: durationSecs, MaxRequests: maxRequests},
	})
	if err != nil {
		return WindowLimitOutcome{}, err
	}
	return outcomes[0], nil
}

// RecordDailyUsage increments today's UTC usage totals for ownerID.
func (s *Service) RecordDailyUsage(ctx context.Context, ownerID string, requestsDelta, unitsDelta int64) (DailyUsageRecord, error) {
	return s.RecordDailyUsageForDate(ctx, ownerID, UnixSecsToUTCDate(s.nowSecs()), requestsDelta, unitsDelta)
}

// RecordDailyUsageForDate increments UTC usage totals for ownerID on an explicit YYYY-MM-DD date.
func (s *Service) RecordDailyUsageForDate(ctx context.Context, ownerID, utcDate string, requestsDelta, unitsDelta int64) (DailyUsageRecord, error) {
	oid, err := validateOwnerID(ownerID)
	if err != nil {
		return DailyUsageRecord{}, err
	}
	dateStr, err := validateUTCDate(utcDate)
	if err != nil {
		return DailyUsageRecord{}, err
	}
	if requestsDelta < 0 || unitsDelta < 0 {
		return DailyUsageRecord{}, wrapError(ErrInvalidInput, "usage deltas must be >= 0", nil)
	}
	s.mu.RLock()
	store := s.store
	s.mu.RUnlock()
	rec, err := store.RecordDailyUsage(ctx, oid, dateStr, requestsDelta, unitsDelta)
	if err != nil {
		if errors.Is(err, ErrInvalidInput) {
			return DailyUsageRecord{}, err
		}
		return DailyUsageRecord{}, wrapError(ErrStorage, "", err)
	}
	return rec, nil
}

// GetDailyUsage reads UTC usage totals for ownerID on utcDate (returning zeros if absent).
func (s *Service) GetDailyUsage(ctx context.Context, ownerID, utcDate string) (DailyUsageRecord, error) {
	oid, err := validateOwnerID(ownerID)
	if err != nil {
		return DailyUsageRecord{}, err
	}
	dateStr, err := validateUTCDate(utcDate)
	if err != nil {
		return DailyUsageRecord{}, err
	}
	s.mu.RLock()
	store := s.store
	s.mu.RUnlock()
	rec, err := store.GetDailyUsage(ctx, oid, dateStr)
	if err != nil {
		return DailyUsageRecord{}, wrapError(ErrStorage, "", err)
	}
	return rec, nil
}

func observeGateway(ctx context.Context, gateway PlanGateway, userID string, previous *PlanEntitlementRecord) (PlanObservation, error) {
	active, err := gateway.ActiveSubscriptions(ctx, userID)
	if err != nil {
		return PlanObservation{}, err
	}
	var checkout *PlanCheckout
	if previous != nil && previous.CheckoutID != "" {
		checkout, err = gateway.Checkout(ctx, previous.CheckoutID)
		if err != nil {
			return PlanObservation{}, err
		}
	} else if previous != nil && previous.CheckoutPendingAt != nil {
		checkout, err = gateway.RecoverCheckout(ctx, userID, *previous.CheckoutPendingAt)
		if err != nil {
			return PlanObservation{}, err
		}
	}

	trackedID := ""
	if previous != nil && previous.SubscriptionID != "" {
		trackedID = previous.SubscriptionID
	} else if checkout != nil && checkout.SubscriptionID != "" {
		trackedID = checkout.SubscriptionID
	}

	tracked := TrackedSubscription{Kind: TrackedNone}
	if trackedID != "" {
		var foundInActive *PlanSubscription
		for i := range active {
			if active[i].ID == trackedID {
				cp := active[i]
				foundInActive = &cp
				break
			}
		}
		if foundInActive != nil {
			tracked = TrackedSubscription{Kind: TrackedFound, Subscription: foundInActive}
		} else {
			sub, err := gateway.Subscription(ctx, trackedID)
			if err != nil {
				return PlanObservation{}, err
			}
			if sub != nil {
				tracked = TrackedSubscription{Kind: TrackedFound, Subscription: sub}
			} else {
				tracked = TrackedSubscription{Kind: TrackedMissing}
			}
		}
	}

	return PlanObservation{Active: active, Tracked: tracked, Checkout: checkout}, nil
}

func sameBasis(a, b *PlanEntitlementRecord) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.UserID == b.UserID &&
		a.Plan == b.Plan &&
		a.Lifetime == b.Lifetime &&
		equalInt64Ptr(a.PaidUntil, b.PaidUntil) &&
		equalInt64Ptr(a.GraceUntil, b.GraceUntil) &&
		equalInt64Ptr(a.PaidAmount, b.PaidAmount) &&
		a.PaidCurrency == b.PaidCurrency &&
		a.SubscriptionID == b.SubscriptionID &&
		a.CheckoutID == b.CheckoutID &&
		a.CheckoutPlan == b.CheckoutPlan &&
		a.CheckoutURL == b.CheckoutURL &&
		equalInt64Ptr(a.CheckoutExpiresAt, b.CheckoutExpiresAt) &&
		equalInt64Ptr(a.CheckoutPendingAt, b.CheckoutPendingAt) &&
		a.CheckoutReservationID == b.CheckoutReservationID &&
		slices.Equal(a.OrphanedCheckoutIDs, b.OrphanedCheckoutIDs) &&
		equalInt64Ptr(a.SyncedAt, b.SyncedAt) &&
		a.SyncFailures == b.SyncFailures &&
		equalInt64Ptr(a.SyncFailedAt, b.SyncFailedAt) &&
		a.SyncError == b.SyncError &&
		equalInt64Ptr(a.NextSyncAt, b.NextSyncAt)
}

func equalInt64Ptr(a, b *int64) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func sanitizeSyncError(msg string) string {
	var b strings.Builder
	count := 0
	for _, r := range msg {
		if count >= maxSyncErrorChars {
			break
		}
		if r < 0x20 || r == 0x7f {
			b.WriteByte(' ')
		} else {
			b.WriteRune(r)
		}
		count++
	}
	return b.String()
}
