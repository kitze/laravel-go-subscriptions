package subscriptions_test

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/crypt"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	"github.com/kitze/laravel-go-subscriptions"
)

func newTestApp(t testing.TB, envVars map[string]string, opts laravel.Options) *laravel.App {
	t.Helper()
	vars := map[string]string{
		"APP_ENV":              "testing",
		"APP_DEBUG":            "true",
		"APP_KEY":              crypt.GenerateKey(crypt.AES256CBC),
		"APP_URL":              "http://localhost",
		"CACHE_STORE":          "memory",
		"SESSION_DRIVER":       "memory",
		"QUEUE_CONNECTION":     "sync",
		"OTEL_SDK_DISABLED":    "true",
		"BROADCAST_CONNECTION": "discard",
		"FEATURE_STORE":        "memory",
		"MAIL_MAILER":          "log",
	}
	for k, v := range envVars {
		vars[k] = v
	}
	env := config.NewEnv(vars)
	opts.Env = env
	opts.Config = config.FromEnv(env)
	app, err := laravel.New(opts)
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	t.Cleanup(func() { _ = app.Close() })
	return app
}

func TestPlanResolutionGraceLifetimeAndStateMachine(t *testing.T) {
	t.Parallel()

	cfg := subscriptions.DefaultConfig()
	cfg.ProProductID = "prod_pro"
	cfg.LifetimeProductID = "prod_life"
	cfg.EnterpriseProductID = "prod_ent"
	catalog := subscriptions.CatalogFromConfig(&cfg)
	timings := cfg.Timings()
	now := int64(1_750_000_000)

	proSub := subscriptions.PlanSubscription{
		ID:               "sub_pro_1",
		ProductID:        "prod_pro",
		Status:           "active",
		CurrentPeriodEnd: now + 3600,
	}
	ent := subscriptions.ResolvePlanEntitlement([]subscriptions.PlanSubscription{proSub}, catalog, timings.GracePeriodSecs, now)
	if ent == nil || ent.Plan != "pro" || ent.PaidUntil != now+3600 || ent.GraceUntil != now+3600+timings.GracePeriodSecs {
		t.Fatalf("unexpected pro entitlement: %+v", ent)
	}

	canceling := proSub
	canceling.CancelAtPeriodEnd = true
	phase := subscriptions.EvaluateSubscriptionPhase(canceling, timings.GracePeriodSecs, now)
	if phase.Kind != subscriptions.PhaseEntitled || phase.GraceUntil != phase.PaidUntil {
		t.Fatalf("cancel_at_period_end must not grant extra grace: %+v", phase)
	}

	lifeSub := subscriptions.PlanSubscription{
		ID:        "sub_life_1",
		ProductID: "prod_life",
		Status:    "active",
	}
	entLife := subscriptions.ResolvePlanEntitlement([]subscriptions.PlanSubscription{proSub, lifeSub}, catalog, timings.GracePeriodSecs, now)
	if entLife == nil || entLife.Plan != "lifetime" || !entLife.Lifetime {
		t.Fatalf("expected lifetime to win over pro: %+v", entLife)
	}

	paidEnd := now + 100
	graceEnd := now + 1000
	rec := &subscriptions.PlanEntitlementRecord{
		UserID:     "u1",
		Plan:       "pro",
		PaidUntil:  &paidEnd,
		GraceUntil: &graceEnd,
	}
	if st := subscriptions.EvaluateEntitlement(rec, catalog, now); st.Kind != subscriptions.StatePaid || st.Plan != "pro" {
		t.Fatalf("expected Paid, got %+v", st)
	}
	if st := subscriptions.EvaluateEntitlement(rec, catalog, now+200); st.Kind != subscriptions.StateGrace || !st.IsInGrace() {
		t.Fatalf("expected Grace, got %+v", st)
	}
	if st := subscriptions.EvaluateEntitlement(rec, catalog, now+1000); st.Kind != subscriptions.StateFree || st.PlanSlug("free") != "free" {
		t.Fatalf("expected Free after grace expiry, got %+v", st)
	}

	lifeRec := &subscriptions.PlanEntitlementRecord{UserID: "u2", Plan: "lifetime", Lifetime: true}
	if st := subscriptions.EvaluateEntitlement(lifeRec, catalog, now+10_000_000_000); st.Kind != subscriptions.StateLifetime || !st.IsLifetime() {
		t.Fatalf("expected StateLifetime, got %+v", st)
	}

	if got := subscriptions.SyncBackoffSecs(1, 300, 3600); got != 300 {
		t.Fatalf("attempt 1 backoff = %d, want 300", got)
	}
	if got := subscriptions.SyncBackoffSecs(3, 300, 3600); got != 1200 {
		t.Fatalf("attempt 3 backoff = %d, want 1200", got)
	}
	if got := subscriptions.SyncBackoffSecs(10, 300, 3600); got != 3600 {
		t.Fatalf("attempt 10 backoff = %d, want 3600", got)
	}
}

type fakeGateway struct {
	mu      sync.Mutex
	active  map[string][]subscriptions.PlanSubscription
	subs    map[string]*subscriptions.PlanSubscription
	failErr error
}

func (f *fakeGateway) ActiveSubscriptions(_ context.Context, userID string) ([]subscriptions.PlanSubscription, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failErr != nil {
		return nil, f.failErr
	}
	return f.active[userID], nil
}

func (f *fakeGateway) Subscription(_ context.Context, subID string) (*subscriptions.PlanSubscription, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failErr != nil {
		return nil, f.failErr
	}
	return f.subs[subID], nil
}

func (f *fakeGateway) Checkout(context.Context, string) (*subscriptions.PlanCheckout, error) {
	return nil, nil
}

func (f *fakeGateway) RecoverCheckout(context.Context, string, int64) (*subscriptions.PlanCheckout, error) {
	return nil, nil
}

func TestSyncCheckoutReservationAndAtomicQuotas(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	cfg := subscriptions.DefaultConfig()
	cfg.ProProductID = "prod_pro"
	cfg.FreeMinuteLimit = 2
	cfg.FreeDayLimit = 2
	cfg.BillingMinuteLimit = 5
	svc, err := subscriptions.NewService(cfg)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	now := int64(1_750_000_020)

	for range 2 {
		out, err := svc.ConsumeRequestLimitAt(ctx, "user_q", subscriptions.DataBucket(), now)
		if err != nil || out.Plan != "free" {
			t.Fatalf("ConsumeRequestLimitAt failed: out=%+v err=%v", out, err)
		}
	}
	_, err = svc.ConsumeRequestLimitAt(ctx, "user_q", subscriptions.DataBucket(), now)
	if !errors.Is(err, subscriptions.ErrRateLimitExceeded) {
		t.Fatalf("expected ErrRateLimitExceeded, got %v", err)
	}
	_, err = svc.ConsumeRequestLimitAt(ctx, "user_q", subscriptions.DataBucket(), now+60)
	if !errors.Is(err, subscriptions.ErrRateLimitExceeded) {
		t.Fatalf("expected day ErrRateLimitExceeded, got %v", err)
	}
	if out, err := svc.ConsumeRequestLimitAt(ctx, "user_q", subscriptions.ClassifyPath("/api/billing/portal"), now); err != nil || out.Plan != "billing" {
		t.Fatalf("billing route must stay open: out=%+v err=%v", out, err)
	}

	var providerCalls atomic.Int32
	res1, err := svc.ReserveCheckoutAt(ctx, "user_co", "pro", now, func(context.Context) (subscriptions.CreatedCheckout, error) {
		providerCalls.Add(1)
		return subscriptions.CreatedCheckout{ID: "co_1", URL: "https://pay.test/co_1", ExpiresAt: now + 3600}, nil
	})
	if err != nil || res1.Reused || res1.URL != "https://pay.test/co_1" {
		t.Fatalf("first checkout failed: %+v err=%v", res1, err)
	}
	res2, err := svc.ReserveCheckoutAt(ctx, "user_co", "pro", now+10, func(context.Context) (subscriptions.CreatedCheckout, error) {
		providerCalls.Add(1)
		return subscriptions.CreatedCheckout{}, nil
	})
	if err != nil || !res2.Reused || providerCalls.Load() != 1 {
		t.Fatalf("expected checkout reuse: %+v err=%v calls=%d", res2, err, providerCalls.Load())
	}
	if _, err := svc.ReserveCheckoutAt(ctx, "user_co", "enterprise", now+10, nil); !errors.Is(err, subscriptions.ErrCheckoutPlanConflict) {
		t.Fatalf("expected ErrCheckoutPlanConflict, got %v", err)
	}

	_, err = svc.ReserveCheckoutAt(ctx, "user_rej", "pro", now, func(context.Context) (subscriptions.CreatedCheckout, error) {
		return subscriptions.CreatedCheckout{}, &subscriptions.CheckoutCreateError{Kind: subscriptions.CheckoutErrRejected, Reason: "bad card"}
	})
	if !errors.Is(err, subscriptions.ErrCheckoutRejected) {
		t.Fatalf("expected ErrCheckoutRejected, got %v", err)
	}
	recRej, _ := svc.GetEntitlement(ctx, "user_rej")
	if recRej.CheckoutState().State != subscriptions.CheckoutStateNone {
		t.Fatalf("rejected checkout should release reservation, got %+v", recRej.CheckoutState())
	}

	_, err = svc.ReserveCheckoutAt(ctx, "user_unc", "pro", now, func(context.Context) (subscriptions.CreatedCheckout, error) {
		return subscriptions.CreatedCheckout{}, &subscriptions.CheckoutCreateError{Kind: subscriptions.CheckoutErrUncertain, Reason: "timeout"}
	})
	if !errors.Is(err, subscriptions.ErrCheckoutUncertain) {
		t.Fatalf("expected ErrCheckoutUncertain, got %v", err)
	}
	if _, err := svc.ReserveCheckoutAt(ctx, "user_unc", "pro", now+5, nil); !errors.Is(err, subscriptions.ErrCheckoutPendingVerification) {
		t.Fatalf("expected ErrCheckoutPendingVerification after uncertain create, got %v", err)
	}

	gw := &fakeGateway{
		active: map[string][]subscriptions.PlanSubscription{
			"user_sync": {{ID: "sub_1", ProductID: "prod_pro", Status: "active", CurrentPeriodEnd: now + 7200}},
		},
		subs: map[string]*subscriptions.PlanSubscription{},
	}
	synced, err := svc.SyncPlanAt(ctx, "user_sync", gw, now)
	if err != nil || synced == nil || synced.Plan != "pro" {
		t.Fatalf("SyncPlanAt failed: synced=%+v err=%v", synced, err)
	}
	gw.failErr = errors.New("503 upstream down")
	if _, err := svc.SyncPlanAt(ctx, "user_sync", gw, now+600); !errors.Is(err, subscriptions.ErrProviderError) {
		t.Fatalf("expected ErrProviderError, got %v", err)
	}
	state, rec, err := svc.ActiveEntitlementAt(ctx, "user_sync", now+600)
	if err != nil || state.Kind != subscriptions.StatePaid || rec.SyncFailures != 1 {
		t.Fatalf("outage must preserve paid entitlement and record failure: state=%+v rec=%+v err=%v", state, rec, err)
	}

	u, err := svc.RecordDailyUsageForDate(ctx, "user_sync", "2026-12-05", 3, 150)
	if err != nil || u.Requests != 3 || u.Units != 150 {
		t.Fatalf("RecordDailyUsageForDate: %+v err=%v", u, err)
	}
	u2, err := svc.RecordDailyUsageForDate(ctx, "user_sync", "2026-12-05", 2, 50)
	if err != nil || u2.Requests != 5 || u2.Units != 200 {
		t.Fatalf("second RecordDailyUsageForDate: %+v err=%v", u2, err)
	}
}

type fakeCustomerGW struct {
	existing *subscriptions.ProviderCustomer
	linked   string
	created  bool
}

func (f *fakeCustomerGW) FindCustomerByEmail(context.Context, string) (*subscriptions.ProviderCustomer, error) {
	return f.existing, nil
}
func (f *fakeCustomerGW) CreateCustomer(_ context.Context, email, externalID, _ string) (*subscriptions.ProviderCustomer, error) {
	f.created = true
	return &subscriptions.ProviderCustomer{ID: "cust_new", Email: email, ExternalID: externalID}, nil
}
func (f *fakeCustomerGW) LinkExternalID(_ context.Context, customerID, externalID string) error {
	f.linked = customerID + ":" + externalID
	return nil
}

func TestSharedOrgCustomerSync(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	gw := &fakeCustomerGW{existing: &subscriptions.ProviderCustomer{ID: "cust_1", Email: "a@b.com", ExternalID: "other_app_user"}}
	out := subscriptions.SyncSharedOrgCustomer(ctx, gw, true, subscriptions.CustomerSyncUser{ID: "my_user", Email: "a@b.com"})
	if out.Status != subscriptions.CustomerSyncSkippedForeignExternalID || gw.linked != "" {
		t.Fatalf("foreign external_id must never be overwritten: %+v linked=%q", out, gw.linked)
	}

	gw2 := &fakeCustomerGW{existing: &subscriptions.ProviderCustomer{ID: "cust_2", Email: "a@b.com"}}
	out2 := subscriptions.SyncSharedOrgCustomer(ctx, gw2, true, subscriptions.CustomerSyncUser{ID: "my_user", Email: "a@b.com"})
	if out2.Status != subscriptions.CustomerSyncLinkedExisting || gw2.linked != "cust_2:my_user" {
		t.Fatalf("expected LinkedExisting: %+v linked=%q", out2, gw2.linked)
	}
}

func TestLaravelEntitlementAndQuotaMiddleware(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_750_000_000, 0)
	pkg := subscriptions.New(func(cfg *subscriptions.Config) {
		cfg.FreeMinuteLimit = 2
		cfg.FreeDayLimit = 10
		cfg.ProMinuteLimit = 5
		cfg.Now = func() time.Time { return now }
	})

	ownerFromHeader := func(r *web.Request) (string, bool) {
		id := r.Header.Get("X-User-ID")
		return id, id != ""
	}

	app := newTestApp(t, nil, laravel.Options{
		Packages: []laravel.Package{pkg},
		Routes: laravel.Routes{
			API: func(route *routing.Router, _ *config.Config) {
				route.Get("/pro-feature", func(r *web.Request) *web.Response {
					state, _ := subscriptions.EntitlementFromContext(r)
					return web.JSON(map[string]any{"plan": state.Plan, "kind": state.Kind})
				}).Middleware(subscriptions.RequirePlan{
					OwnerResolver: ownerFromHeader,
					MinPlan:       "pro",
				})

				route.Get("/lifetime-only", func(r *web.Request) *web.Response {
					state, _ := subscriptions.EntitlementFromContext(r)
					return web.JSON(map[string]any{"plan": state.Plan, "kind": state.Kind})
				}).Middleware(subscriptions.RequirePlan{
					OwnerResolver: ownerFromHeader,
					MinPlan:       "lifetime",
				})

				route.Get("/strict-no-grace", func(r *web.Request) *web.Response {
					return web.JSON(map[string]any{"ok": true})
				}).Middleware(subscriptions.RequirePlan{
					OwnerResolver: ownerFromHeader,
					MinPlan:       "pro",
					DenyGrace:     true,
				})

				route.Get("/data", func(r *web.Request) *web.Response {
					return web.JSON(map[string]any{"ok": true})
				}).Middleware(subscriptions.EnforceQuota{
					OwnerResolver: ownerFromHeader,
				})
			},
			Web: func(route *routing.Router, _ *config.Config) {
				route.Get("/pro-page", func(r *web.Request) *web.Response {
					return web.Text("pro content")
				}).Middleware(subscriptions.RequirePlan{
					OwnerResolver:  ownerFromHeader,
					MinPlan:        "pro",
					RejectRedirect: "/pricing",
				})
			},
		},
	})

	appCtx := app.Context(context.Background())
	svc := subscriptions.From(appCtx)
	paidEnd := now.Unix() + 3600
	graceEnd := now.Unix() + 86400
	pastPaid := now.Unix() - 10

	_ = svc.UpsertEntitlement(appCtx, subscriptions.PlanEntitlementRecord{
		UserID: "u_pro", Plan: "pro", PaidUntil: &paidEnd, GraceUntil: &graceEnd,
	})
	_ = svc.UpsertEntitlement(appCtx, subscriptions.PlanEntitlementRecord{
		UserID: "u_grace", Plan: "pro", PaidUntil: &pastPaid, GraceUntil: &graceEnd,
	})
	_ = svc.UpsertEntitlement(appCtx, subscriptions.PlanEntitlementRecord{
		UserID: "u_life", Plan: "lifetime", Lifetime: true,
	})

	doReq := func(path, userID, accept string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if userID != "" {
			req.Header.Set("X-User-ID", userID)
		}
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		rec := httptest.NewRecorder()
		app.ServeHTTP(rec, req)
		return rec
	}

	if rec := doReq("/api/pro-feature", "", "application/json"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth status=%d, want 401", rec.Code)
	}
	if rec := doReq("/api/pro-feature", "u_free", "application/json"); rec.Code != http.StatusPaymentRequired {
		t.Fatalf("free api status=%d, want 402", rec.Code)
	}
	if rec := doReq("/pro-page", "u_free", "text/html"); rec.Code != http.StatusFound || rec.Header().Get("Location") != "/pricing" {
		t.Fatalf("free web status=%d loc=%q, want 302 /pricing", rec.Code, rec.Header().Get("Location"))
	}

	rec := doReq("/api/pro-feature", "u_pro", "application/json")
	var payload map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &payload)
	if rec.Code != http.StatusOK || payload["plan"] != "pro" || payload["kind"] != "paid" {
		t.Fatalf("pro api failed: code=%d body=%v", rec.Code, payload)
	}
	if rec := doReq("/api/lifetime-only", "u_pro", "application/json"); rec.Code != http.StatusPaymentRequired {
		t.Fatalf("pro on lifetime-only status=%d, want 402", rec.Code)
	}

	recG := doReq("/api/pro-feature", "u_grace", "application/json")
	var payloadG map[string]any
	_ = json.Unmarshal(recG.Body.Bytes(), &payloadG)
	if recG.Code != http.StatusOK || payloadG["kind"] != "grace" {
		t.Fatalf("grace api failed: code=%d body=%v", recG.Code, payloadG)
	}
	if rec := doReq("/api/strict-no-grace", "u_grace", "application/json"); rec.Code != http.StatusPaymentRequired {
		t.Fatalf("strict-no-grace status=%d, want 402", rec.Code)
	}

	recL := doReq("/api/lifetime-only", "u_life", "application/json")
	var payloadL map[string]any
	_ = json.Unmarshal(recL.Body.Bytes(), &payloadL)
	if recL.Code != http.StatusOK || payloadL["plan"] != "lifetime" || payloadL["kind"] != "lifetime" {
		t.Fatalf("lifetime api failed: code=%d body=%v", recL.Code, payloadL)
	}

	r1 := doReq("/api/data", "u_free", "application/json")
	if r1.Code != http.StatusOK || r1.Header().Get("X-RateLimit-Plan") != "free" || r1.Header().Get("X-RateLimit-Remaining") != "1" {
		t.Fatalf("data req 1 failed: code=%d hdr=%v", r1.Code, r1.Header())
	}
	r2 := doReq("/api/data", "u_free", "application/json")
	if r2.Code != http.StatusOK || r2.Header().Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("data req 2 failed: code=%d hdr=%v", r2.Code, r2.Header())
	}
	r3 := doReq("/api/data", "u_free", "application/json")
	if r3.Code != http.StatusTooManyRequests || r3.Header().Get("Retry-After") != "20" {
		t.Fatalf("data req 3 expected 429 + Retry-After=20 under injected clock: code=%d hdr=%v", r3.Code, r3.Header())
	}
}

type hookGateway struct {
	mu         sync.Mutex
	activeFn   func(ctx context.Context, userID string) ([]subscriptions.PlanSubscription, error)
	subFn      func(ctx context.Context, subID string) (*subscriptions.PlanSubscription, error)
	checkoutFn func(ctx context.Context, checkoutID string) (*subscriptions.PlanCheckout, error)
	recoverFn  func(ctx context.Context, userID string, pendingSince int64) (*subscriptions.PlanCheckout, error)
}

func (h *hookGateway) ActiveSubscriptions(ctx context.Context, userID string) ([]subscriptions.PlanSubscription, error) {
	if h.activeFn != nil {
		return h.activeFn(ctx, userID)
	}
	return nil, nil
}
func (h *hookGateway) Subscription(ctx context.Context, subID string) (*subscriptions.PlanSubscription, error) {
	if h.subFn != nil {
		return h.subFn(ctx, subID)
	}
	return nil, nil
}
func (h *hookGateway) Checkout(ctx context.Context, checkoutID string) (*subscriptions.PlanCheckout, error) {
	if h.checkoutFn != nil {
		return h.checkoutFn(ctx, checkoutID)
	}
	return nil, nil
}
func (h *hookGateway) RecoverCheckout(ctx context.Context, userID string, pendingSince int64) (*subscriptions.PlanCheckout, error) {
	if h.recoverFn != nil {
		return h.recoverFn(ctx, userID, pendingSince)
	}
	return nil, nil
}

func TestSecurityRegressionsLifetimeGatingLapsedCleanupConcurrencyQuotasAndOverflow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	cfg := subscriptions.DefaultConfig()
	cfg.ProProductID = "prod_pro"
	cfg.LifetimeProductID = "prod_life"
	cfg.GracePeriodSecs = 100
	cfg.CheckoutReservationTTLSecs = 1
	cfg.CheckoutStaleSecs = 60
	svc, err := subscriptions.NewService(cfg)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	now := int64(1_750_000_000)

	// 1. Incomplete/refunded/revoked/unknown lifetime purchases must NEVER grant permanent StateLifetime.
	for _, status := range []string{"incomplete", "pending", "refunded", "revoked", "failed", "unknown_status", ""} {
		ent := subscriptions.ResolvePlanEntitlement([]subscriptions.PlanSubscription{{
			ID:        "sub_life_" + status,
			ProductID: "prod_life",
			Status:    status,
		}}, svc.Catalog(), cfg.GracePeriodSecs, now)
		if ent != nil {
			t.Fatalf("lifetime status %q must not resolve to entitlement, got %+v", status, ent)
		}
	}
	phasePending := subscriptions.EvaluateSubscriptionPhase(subscriptions.PlanSubscription{Status: "incomplete", Lifetime: true}, 100, now)
	if phasePending.Kind != subscriptions.PhasePending {
		t.Fatalf("incomplete lifetime phase = %+v, want PhasePending", phasePending)
	}
	phaseRefunded := subscriptions.EvaluateSubscriptionPhase(subscriptions.PlanSubscription{Status: "refunded", Lifetime: true}, 100, now)
	if phaseRefunded.Kind != subscriptions.PhaseEnded {
		t.Fatalf("refunded lifetime phase = %+v, want PhaseEnded", phaseRefunded)
	}

	// 2. Lapsed past_due subscription past grace ends cleanly so the user can re-subscribe.
	pastPeriod := now - 200
	lapsedGW := &hookGateway{
		subFn: func(context.Context, string) (*subscriptions.PlanSubscription, error) {
			return &subscriptions.PlanSubscription{
				ID:               "sub_lapsed",
				ProductID:        "prod_pro",
				Status:           "past_due",
				CurrentPeriodEnd: pastPeriod,
			}, nil
		},
	}
	_ = svc.UpsertEntitlement(ctx, subscriptions.PlanEntitlementRecord{
		UserID: "u_lapsed", Plan: "pro", SubscriptionID: "sub_lapsed", PaidUntil: &pastPeriod,
	})
	recLapsed, err := svc.SyncPlanAt(ctx, "u_lapsed", lapsedGW, now)
	if err != nil {
		t.Fatalf("SyncPlanAt lapsed: %v", err)
	}
	if recLapsed.Plan != "free" || recLapsed.SubscriptionID != "" {
		t.Fatalf("expected lapsed past_due sub past grace to clear to free, got %+v", recLapsed)
	}
	if _, err := svc.ReserveCheckoutAt(ctx, "u_lapsed", "pro", now, func(context.Context) (subscriptions.CreatedCheckout, error) {
		return subscriptions.CreatedCheckout{ID: "co_re", URL: "https://pay.test/re", ExpiresAt: now + 300}, nil
	}); err != nil {
		t.Fatalf("user after lapsed sub should be able to re-subscribe: %v", err)
	}

	// 3. Missing expired open checkout (Checkout() returns nil, nil) clears once past CheckoutStaleSecs.
	exp := now + 60
	pend := now
	_ = svc.UpsertEntitlement(ctx, subscriptions.PlanEntitlementRecord{
		UserID:            "u_missing_co",
		Plan:              "free",
		CheckoutID:        "co_gone",
		CheckoutPlan:      "pro",
		CheckoutURL:       "https://pay.test/gone",
		CheckoutExpiresAt: &exp,
		CheckoutPendingAt: &pend,
	})
	recCleared, err := svc.SyncPlanAt(ctx, "u_missing_co", &hookGateway{}, now+1000)
	if err != nil {
		t.Fatalf("SyncPlanAt missing checkout: %v", err)
	}
	if recCleared.CheckoutID != "" || recCleared.CheckoutPendingAt != nil {
		t.Fatalf("expected missing expired checkout to clear after stale window, got %+v", recCleared)
	}

	// 4. Late checkout rejection callback must NOT clear a newer reservation.
	enteredA := make(chan struct{})
	releaseA := make(chan struct{})
	errACh := make(chan error, 1)
	go func() {
		_, err := svc.ReserveCheckoutAt(ctx, "u_race_co", "pro", 1000, func(context.Context) (subscriptions.CreatedCheckout, error) {
			close(enteredA)
			<-releaseA
			return subscriptions.CreatedCheckout{}, &subscriptions.CheckoutCreateError{Kind: subscriptions.CheckoutErrRejected, Reason: "declined"}
		})
		errACh <- err
	}()
	<-enteredA
	// Reconciliation expires A's reservation at t=1002.
	if _, err := svc.SyncPlanAt(ctx, "u_race_co", &hookGateway{}, 1002); err != nil {
		t.Fatalf("SyncPlanAt expire A: %v", err)
	}
	// B reserves at t=1003 and stays in flight.
	enteredB := make(chan struct{})
	releaseB := make(chan struct{})
	errBCh := make(chan error, 1)
	go func() {
		_, err := svc.ReserveCheckoutAt(ctx, "u_race_co", "pro", 1003, func(context.Context) (subscriptions.CreatedCheckout, error) {
			close(enteredB)
			<-releaseB
			return subscriptions.CreatedCheckout{ID: "co_B", URL: "https://pay.test/B", ExpiresAt: 2000}, nil
		})
		errBCh <- err
	}()
	<-enteredB
	// Now A fails with CheckoutErrRejected -> must NOT clear B's reservation!
	close(releaseA)
	if err := <-errACh; !errors.Is(err, subscriptions.ErrCheckoutRejected) {
		t.Fatalf("A err = %v, want ErrCheckoutRejected", err)
	}
	// Attempting C while B is still reserved must fail with ErrCheckoutPendingVerification.
	if _, err := svc.ReserveCheckoutAt(ctx, "u_race_co", "pro", 1004, nil); !errors.Is(err, subscriptions.ErrCheckoutPendingVerification) {
		t.Fatalf("expected B reservation to remain intact, got C err = %v", err)
	}
	close(releaseB)
	if err := <-errBCh; err != nil {
		t.Fatalf("B should succeed cleanly: %v", err)
	}

	// 5. Concurrent SyncPlanAt detects any record change (not just IDs) and retries instead of overwriting newer cancellation.
	initEnd := int64(1002)
	initGrace := int64(1102)
	_ = svc.UpsertEntitlement(ctx, subscriptions.PlanEntitlementRecord{
		UserID: "u_conc_sync", Plan: "pro", SubscriptionID: "sub_c", PaidUntil: &initEnd, GraceUntil: &initGrace,
	})
	syncAStarted := make(chan struct{})
	syncAResume := make(chan struct{})
	var syncACalls atomic.Int32
	gwA := &hookGateway{
		activeFn: func(context.Context, string) ([]subscriptions.PlanSubscription, error) {
			n := syncACalls.Add(1)
			if n == 1 {
				close(syncAStarted)
				<-syncAResume
				return []subscriptions.PlanSubscription{{ID: "sub_c", ProductID: "prod_pro", Status: "active", CurrentPeriodEnd: 1002, CancelAtPeriodEnd: false}}, nil
			}
			// On retry, sees the newer CancelAtPeriodEnd: true state.
			return []subscriptions.PlanSubscription{{ID: "sub_c", ProductID: "prod_pro", Status: "active", CurrentPeriodEnd: 1002, CancelAtPeriodEnd: true}}, nil
		},
	}
	gwB := &hookGateway{
		activeFn: func(context.Context, string) ([]subscriptions.PlanSubscription, error) {
			return []subscriptions.PlanSubscription{{ID: "sub_c", ProductID: "prod_pro", Status: "active", CurrentPeriodEnd: 1002, CancelAtPeriodEnd: true}}, nil
		},
	}
	syncADone := make(chan *subscriptions.PlanEntitlementRecord, 1)
	go func() {
		rec, _ := svc.SyncPlanAt(ctx, "u_conc_sync", gwA, 1000)
		syncADone <- rec
	}()
	<-syncAStarted
	if _, err := svc.SyncPlanAt(ctx, "u_conc_sync", gwB, 1001); err != nil {
		t.Fatalf("SyncPlanAt B: %v", err)
	}
	close(syncAResume)
	finalConc := <-syncADone
	if finalConc == nil || finalConc.GraceUntil == nil || *finalConc.GraceUntil != 1002 || syncACalls.Load() < 2 {
		t.Fatalf("stale sync A overwrote newer cancellation: rec=%+v calls=%d", finalConc, syncACalls.Load())
	}
	if finalConc.SyncedAt == nil || *finalConc.SyncedAt < 1001 {
		t.Fatalf("retried sync A regressed SyncedAt: %+v", finalConc.SyncedAt)
	}
	wantMinNextSync := int64(1001) + cfg.SyncIntervalSecs
	if finalConc.NextSyncAt == nil || *finalConc.NextSyncAt < wantMinNextSync {
		t.Fatalf("retried sync A regressed NextSyncAt: got=%v want>=%d", finalConc.NextSyncAt, wantMinNextSync)
	}

	// 6. Out-of-order timestamps must NOT reset a live quota window.
	if _, err := svc.ConsumeWindow(ctx, "u_ooo", "minute", 60, 2, 120); err != nil {
		t.Fatalf("call 1 (t=120): %v", err)
	}
	if _, err := svc.ConsumeWindow(ctx, "u_ooo", "minute", 60, 2, 119); err != nil {
		t.Fatalf("call 2 (t=119): %v", err)
	}
	if _, err := svc.ConsumeWindow(ctx, "u_ooo", "minute", 60, 2, 120); !errors.Is(err, subscriptions.ErrRateLimitExceeded) {
		t.Fatalf("3rd call in window 120 must be rate-limited despite earlier t=119, got %v", err)
	}

	// 7. RecordDailyUsageForDate rejects int64 overflow instead of wrapping negative.
	if _, err := svc.RecordDailyUsageForDate(ctx, "u_ovf", "2026-12-05", math.MaxInt64, math.MaxInt64); err != nil {
		t.Fatalf("initial max usage: %v", err)
	}
	if _, err := svc.RecordDailyUsageForDate(ctx, "u_ovf", "2026-12-05", 1, 1); !errors.Is(err, subscriptions.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput on usage overflow, got %v", err)
	}

	// 8. Raw provider error details must not be surfaced in HTTP-facing Message (while Unwrap keeps cause).
	secretErr := errors.New("https://secret-internal.local?token=leak123")
	_, errProv := svc.SyncPlanAt(ctx, "u_err_leak", &hookGateway{
		activeFn: func(context.Context, string) ([]subscriptions.PlanSubscription, error) { return nil, secretErr },
	}, now)
	if !errors.Is(errProv, subscriptions.ErrProviderError) || !errors.Is(errProv, secretErr) {
		t.Fatalf("expected wrapped ErrProviderError, got %v", errProv)
	}
	if strings.Contains(errProv.Error(), "leak123") {
		t.Fatalf("provider error leaked raw cause in Message: %q", errProv.Error())
	}

	// 9. ClassifyPath must not treat /billing-export or /api/billing-dump as BucketBilling.
	if b := subscriptions.ClassifyPath("/billing-export"); b.Kind != subscriptions.BucketData {
		t.Fatalf("/billing-export misclassified as %v", b.Kind)
	}
	if b := subscriptions.ClassifyPath("/api/billing-dump"); b.Kind != subscriptions.BucketData {
		t.Fatalf("/api/billing-dump misclassified as %v", b.Kind)
	}
	if b := subscriptions.ClassifyPath("/billing"); b.Kind != subscriptions.BucketBilling {
		t.Fatalf("/billing misclassified as %v", b.Kind)
	}

	// 10. Concurrent PlanCatalog AddTier + reads must be race-free.
	var catWG sync.WaitGroup
	for i := range 8 {
		catWG.Add(2)
		go func(n int) {
			defer catWG.Done()
			svc.Catalog().AddTier(subscriptions.NewPlanTier("custom", "Custom", uint32(n+1), 100, 1000))
		}(i)
		go func() {
			defer catWG.Done()
			_, _ = svc.Catalog().LimitsFor("custom")
			_ = svc.Catalog().PaidTiersHighestFirst()
		}()
	}
	catWG.Wait()
}
