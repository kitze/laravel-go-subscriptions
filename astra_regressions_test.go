package subscriptions_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/crypt"

	"github.com/kitze/laravel-go-subscriptions"
)

type customDurableStore struct {
	*subscriptions.MemoryStore
	onUpdate func(ctx context.Context, userID string, fn func(current *subscriptions.PlanEntitlementRecord) (*subscriptions.PlanEntitlementRecord, error)) (*subscriptions.PlanEntitlementRecord, error)
}

func (c *customDurableStore) UpdateEntitlement(ctx context.Context, userID string, fn func(current *subscriptions.PlanEntitlementRecord) (*subscriptions.PlanEntitlementRecord, error)) (*subscriptions.PlanEntitlementRecord, error) {
	if c.onUpdate != nil {
		return c.onUpdate(ctx, userID, fn)
	}
	return c.MemoryStore.UpdateEntitlement(ctx, userID, fn)
}

func TestAstraAuditRegressions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := int64(1_750_000_000)

	t.Run("newly_completed_checkout_missing_sub_preserves_checkout_until_visible", func(t *testing.T) {
		t.Parallel()
		store := subscriptions.NewMemoryStore()
		cfg := subscriptions.DefaultConfig()
		cfg.ProProductID = "prod_pro"
		cfg.Store = store
		svc, err := subscriptions.NewService(cfg)
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}
		exp := now + 3600
		pend := now
		_ = svc.UpsertEntitlement(ctx, subscriptions.PlanEntitlementRecord{
			UserID:            "u_eventual",
			Plan:              "free",
			CheckoutID:        "co_ev",
			CheckoutPlan:      "pro",
			CheckoutURL:       "https://pay.test/co_ev",
			CheckoutExpiresAt: &exp,
			CheckoutPendingAt: &pend,
		})

		var subCalls atomic.Int32
		gw := &hookGateway{
			checkoutFn: func(context.Context, string) (*subscriptions.PlanCheckout, error) {
				return &subscriptions.PlanCheckout{
					ID:             "co_ev",
					URL:            "https://pay.test/co_ev",
					Status:         "succeeded",
					ExpiresAt:      exp,
					SubscriptionID: "sub_ev",
				}, nil
			},
			subFn: func(context.Context, string) (*subscriptions.PlanSubscription, error) {
				if subCalls.Add(1) == 1 {
					return nil, nil // Not visible yet.
				}
				return &subscriptions.PlanSubscription{
					ID:               "sub_ev",
					ProductID:        "prod_pro",
					Status:           "active",
					CurrentPeriodEnd: now + 86400,
				}, nil
			},
		}

		rec1, err := svc.SyncPlanAt(ctx, "u_eventual", gw, now+10)
		if err != nil {
			t.Fatalf("first sync: %v", err)
		}
		if rec1.CheckoutID != "co_ev" || rec1.CheckoutState().State != subscriptions.CheckoutStateOpen {
			t.Fatalf("expected checkout preserved while sub not yet visible, got %+v", rec1)
		}
		due, err := store.ListDueUserIDs(ctx, now+cfg.SyncIntervalSecs+20, 10)
		if err != nil || len(due) != 1 || due[0] != "u_eventual" {
			t.Fatalf("expected account to remain due for reconciliation, got %v err=%v", due, err)
		}

		rec2, err := svc.SyncPlanAt(ctx, "u_eventual", gw, now+cfg.SyncIntervalSecs+20)
		if err != nil {
			t.Fatalf("second sync: %v", err)
		}
		if rec2.Plan != "pro" || rec2.SubscriptionID != "sub_ev" || rec2.CheckoutID != "" {
			t.Fatalf("expected pro activation on second sync, got %+v", rec2)
		}
	})

	t.Run("incomplete_subscription_keeps_checkout_open_until_paid", func(t *testing.T) {
		t.Parallel()
		cfg := subscriptions.DefaultConfig()
		cfg.ProProductID = "prod_pro"
		svc, err := subscriptions.NewService(cfg)
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}
		exp := now + 3600
		pend := now
		_ = svc.UpsertEntitlement(ctx, subscriptions.PlanEntitlementRecord{
			UserID:            "u_inc",
			Plan:              "free",
			CheckoutID:        "co_inc",
			CheckoutPlan:      "pro",
			CheckoutURL:       "https://pay.test/co_inc",
			CheckoutExpiresAt: &exp,
			CheckoutPendingAt: &pend,
		})

		subStatus := "incomplete"
		gw := &hookGateway{
			checkoutFn: func(context.Context, string) (*subscriptions.PlanCheckout, error) {
				return &subscriptions.PlanCheckout{
					ID:             "co_inc",
					URL:            "https://pay.test/co_inc",
					Status:         "open",
					ExpiresAt:      exp,
					SubscriptionID: "sub_inc",
				}, nil
			},
			subFn: func(context.Context, string) (*subscriptions.PlanSubscription, error) {
				return &subscriptions.PlanSubscription{
					ID:               "sub_inc",
					ProductID:        "prod_pro",
					Status:           subStatus,
					CurrentPeriodEnd: now + 86400,
				}, nil
			},
		}

		rec1, err := svc.SyncPlanAt(ctx, "u_inc", gw, now+5)
		if err != nil {
			t.Fatalf("sync incomplete: %v", err)
		}
		if rec1.CheckoutState().State != subscriptions.CheckoutStateOpen || rec1.CheckoutURL != "https://pay.test/co_inc" {
			t.Fatalf("incomplete sub must keep CheckoutStateOpen & URL, got %+v", rec1.CheckoutState())
		}

		subStatus = "active"
		rec2, err := svc.SyncPlanAt(ctx, "u_inc", gw, now+10)
		if err != nil {
			t.Fatalf("sync active: %v", err)
		}
		if rec2.CheckoutState().State != subscriptions.CheckoutStateActive || rec2.Plan != "pro" {
			t.Fatalf("expected active state after payment completes, got %+v", rec2)
		}
	})

	t.Run("late_successful_checkout_superseded_cancels_or_records_orphan", func(t *testing.T) {
		t.Parallel()
		var canceledIDs []string
		var canceledMu sync.Mutex

		cfg := subscriptions.DefaultConfig()
		cfg.ProProductID = "prod_pro"
		cfg.CheckoutReservationTTLSecs = 1
		cfg.CancelCheckout = func(_ context.Context, co subscriptions.CreatedCheckout) error {
			canceledMu.Lock()
			canceledIDs = append(canceledIDs, co.ID)
			canceledMu.Unlock()
			return nil
		}
		svc, err := subscriptions.NewService(cfg)
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}

		enteredA := make(chan struct{})
		releaseA := make(chan struct{})
		errACh := make(chan error, 1)
		var observedIdemKey string
		go func() {
			_, err := svc.ReserveCheckoutAt(ctx, "u_late_ok", "pro", 1000, func(c context.Context) (subscriptions.CreatedCheckout, error) {
				observedIdemKey, _ = subscriptions.CheckoutIdempotencyKey(c)
				close(enteredA)
				<-releaseA
				return subscriptions.CreatedCheckout{ID: "co_A_late", URL: "https://pay.test/A", ExpiresAt: 2000}, nil
			})
			errACh <- err
		}()
		<-enteredA
		if _, err := svc.SyncPlanAt(ctx, "u_late_ok", &hookGateway{}, 1002); err != nil {
			t.Fatalf("expire A: %v", err)
		}
		if _, err := svc.ReserveCheckoutAt(ctx, "u_late_ok", "pro", 1003, func(context.Context) (subscriptions.CreatedCheckout, error) {
			return subscriptions.CreatedCheckout{ID: "co_B_win", URL: "https://pay.test/B", ExpiresAt: 2000}, nil
		}); err != nil {
			t.Fatalf("reserve B: %v", err)
		}
		close(releaseA)
		if err := <-errACh; !errors.Is(err, subscriptions.ErrCheckoutPendingVerification) {
			t.Fatalf("late A err=%v, want ErrCheckoutPendingVerification", err)
		}
		if observedIdemKey == "" {
			t.Fatal("expected idempotency key on checkout create context")
		}
		canceledMu.Lock()
		gotCanceled := append([]string(nil), canceledIDs...)
		canceledMu.Unlock()
		if len(gotCanceled) != 1 || gotCanceled[0] != "co_A_late" {
			t.Fatalf("expected superseded checkout co_A_late to be canceled, got %v", gotCanceled)
		}

		// Without CancelCheckout hook, superseded checkout ID must be durably recorded in OrphanedCheckoutIDs.
		cfgNoCancel := subscriptions.DefaultConfig()
		cfgNoCancel.ProProductID = "prod_pro"
		cfgNoCancel.CheckoutReservationTTLSecs = 1
		svc2, _ := subscriptions.NewService(cfgNoCancel)
		enteredA2 := make(chan struct{})
		releaseA2 := make(chan struct{})
		errA2Ch := make(chan error, 1)
		go func() {
			_, err := svc2.ReserveCheckoutAt(ctx, "u_orphan", "pro", 1000, func(context.Context) (subscriptions.CreatedCheckout, error) {
				close(enteredA2)
				<-releaseA2
				return subscriptions.CreatedCheckout{ID: "co_orphan_1", URL: "https://pay.test/orphan", ExpiresAt: 2000}, nil
			})
			errA2Ch <- err
		}()
		<-enteredA2
		_, _ = svc2.SyncPlanAt(ctx, "u_orphan", &hookGateway{}, 1002)
		_, _ = svc2.ReserveCheckoutAt(ctx, "u_orphan", "pro", 1003, func(context.Context) (subscriptions.CreatedCheckout, error) {
			return subscriptions.CreatedCheckout{ID: "co_B2", URL: "https://pay.test/B2", ExpiresAt: 2000}, nil
		})
		close(releaseA2)
		<-errA2Ch
		recOrphan, err := svc2.GetEntitlement(ctx, "u_orphan")
		if err != nil || recOrphan == nil || len(recOrphan.OrphanedCheckoutIDs) != 1 || recOrphan.OrphanedCheckoutIDs[0] != "co_orphan_1" {
			t.Fatalf("expected co_orphan_1 recorded in OrphanedCheckoutIDs, got %+v err=%v", recOrphan, err)
		}
	})

	t.Run("production_requires_durable_store_and_recreation_preserves_state", func(t *testing.T) {
		t.Parallel()
		prodEnv := config.NewEnv(map[string]string{
			"APP_ENV":              "production",
			"APP_DEBUG":            "false",
			"APP_KEY":              crypt.GenerateKey(crypt.AES256CBC),
			"APP_URL":              "https://app.example.com",
			"CACHE_STORE":          "memory",
			"SESSION_DRIVER":       "memory",
			"QUEUE_CONNECTION":     "sync",
			"OTEL_SDK_DISABLED":    "true",
			"BROADCAST_CONNECTION": "discard",
			"FEATURE_STORE":        "memory",
			"MAIL_MAILER":          "log",
		})
		_, err := laravel.New(laravel.Options{
			Env:      prodEnv,
			Config:   config.FromEnv(prodEnv),
			Packages: []laravel.Package{subscriptions.New()},
		})
		if !errors.Is(err, subscriptions.ErrInvalidConfig) {
			t.Fatalf("production registration without durable store err=%v, want ErrInvalidConfig", err)
		}

		durable := &customDurableStore{MemoryStore: subscriptions.NewMemoryStore()}
		app1, err := laravel.New(laravel.Options{
			Env:    prodEnv,
			Config: config.FromEnv(prodEnv),
			Packages: []laravel.Package{subscriptions.New(func(cfg *subscriptions.Config) {
				cfg.Store = durable
				cfg.ProProductID = "prod_pro"
			})},
		})
		if err != nil {
			t.Fatalf("production registration with durable store failed: %v", err)
		}
		paidUntil := now + 3600
		svc1 := subscriptions.From(app1.Context(ctx))
		if err := svc1.UpsertEntitlement(ctx, subscriptions.PlanEntitlementRecord{
			UserID: "u_persist", Plan: "pro", PaidUntil: &paidUntil,
		}); err != nil {
			t.Fatalf("upsert: %v", err)
		}
		_ = app1.Close()

		app2, err := laravel.New(laravel.Options{
			Env:    prodEnv,
			Config: config.FromEnv(prodEnv),
			Packages: []laravel.Package{subscriptions.New(func(cfg *subscriptions.Config) {
				cfg.Store = durable
				cfg.ProProductID = "prod_pro"
			})},
		})
		if err != nil {
			t.Fatalf("recreated app: %v", err)
		}
		defer func() { _ = app2.Close() }()
		st, _, err := subscriptions.From(app2.Context(ctx)).ActiveEntitlementAt(ctx, "u_persist", now)
		if err != nil || st.Kind != subscriptions.StatePaid || st.Plan != "pro" {
			t.Fatalf("expected persisted entitlement after service recreation, got st=%+v err=%v", st, err)
		}
	})

	t.Run("exhausted_optimistic_retries_return_ErrSyncConflict_and_defer_batch", func(t *testing.T) {
		t.Parallel()
		base := subscriptions.NewMemoryStore()
		var seq atomic.Int64
		store := &customDurableStore{
			MemoryStore: base,
			onUpdate: func(ctx context.Context, userID string, fn func(current *subscriptions.PlanEntitlementRecord) (*subscriptions.PlanEntitlementRecord, error)) (*subscriptions.PlanEntitlementRecord, error) {
				// Mutate record before every update attempt so sameBasis always mismatches.
				n := seq.Add(1)
				ts := now + n
				_ = base.UpsertEntitlement(ctx, subscriptions.PlanEntitlementRecord{
					UserID: userID, Plan: "pro", SubscriptionID: "sub_conflict", SyncedAt: &ts,
				})
				return base.UpdateEntitlement(ctx, userID, fn)
			},
		}
		cfg := subscriptions.DefaultConfig()
		cfg.ProProductID = "prod_pro"
		cfg.Store = store
		svc, _ := subscriptions.NewService(cfg)
		_ = base.UpsertEntitlement(ctx, subscriptions.PlanEntitlementRecord{
			UserID: "u_conf", Plan: "pro", SubscriptionID: "sub_conflict",
		})
		gw := &hookGateway{
			activeFn: func(context.Context, string) ([]subscriptions.PlanSubscription, error) {
				return []subscriptions.PlanSubscription{{ID: "sub_conflict", ProductID: "prod_pro", Status: "active", CurrentPeriodEnd: now + 3600}}, nil
			},
		}
		if _, err := svc.SyncPlanAt(ctx, "u_conf", gw, now); !errors.Is(err, subscriptions.ErrSyncConflict) {
			t.Fatalf("expected ErrSyncConflict, got %v", err)
		}
		rep, err := svc.RefreshDuePlansAt(ctx, gw, 10, 1, 0, now+1000)
		if err != nil || rep.Synced != 0 || rep.Deferred != 1 {
			t.Fatalf("expected conflict deferred in batch report, got %+v err=%v", rep, err)
		}
	})

	t.Run("older_failed_sync_does_not_overwrite_newer_successful_sync", func(t *testing.T) {
		t.Parallel()
		cfg := subscriptions.DefaultConfig()
		cfg.ProProductID = "prod_pro"
		svc, _ := subscriptions.NewService(cfg)
		_ = svc.UpsertEntitlement(ctx, subscriptions.PlanEntitlementRecord{
			UserID: "u_fail_race", Plan: "pro", SubscriptionID: "sub_fr",
		})

		aStarted := make(chan struct{})
		aRelease := make(chan struct{})
		gwA := &hookGateway{
			activeFn: func(context.Context, string) ([]subscriptions.PlanSubscription, error) {
				close(aStarted)
				<-aRelease
				return nil, errors.New("stale outage")
			},
		}
		gwB := &hookGateway{
			activeFn: func(context.Context, string) ([]subscriptions.PlanSubscription, error) {
				return []subscriptions.PlanSubscription{{ID: "sub_fr", ProductID: "prod_pro", Status: "active", CurrentPeriodEnd: now + 7200}}, nil
			},
		}
		errCh := make(chan error, 1)
		go func() {
			_, err := svc.SyncPlanAt(ctx, "u_fail_race", gwA, now)
			errCh <- err
		}()
		<-aStarted
		recB, err := svc.SyncPlanAt(ctx, "u_fail_race", gwB, now+5)
		if err != nil || recB == nil {
			t.Fatalf("sync B failed: %v", err)
		}
		close(aRelease)
		if err := <-errCh; !errors.Is(err, subscriptions.ErrProviderError) {
			t.Fatalf("sync A err=%v, want ErrProviderError", err)
		}
		after, err := svc.GetEntitlement(ctx, "u_fail_race")
		if err != nil || after.SyncFailures != 0 || after.SyncError != "" || after.SyncedAt == nil || *after.SyncedAt != now+5 {
			t.Fatalf("stale failed sync overwrote newer success: %+v err=%v", after, err)
		}
	})

	t.Run("refresh_budget_cancels_stalled_gateway_via_context", func(t *testing.T) {
		t.Parallel()
		cfg := subscriptions.DefaultConfig()
		cfg.ProProductID = "prod_pro"
		svc, _ := subscriptions.NewService(cfg)
		for i := range 3 {
			_ = svc.UpsertEntitlement(ctx, subscriptions.PlanEntitlementRecord{
				UserID: fmt.Sprintf("u_slow_%d", i), Plan: "pro", SubscriptionID: fmt.Sprintf("sub_%d", i),
			})
		}
		gw := &hookGateway{
			activeFn: func(c context.Context, _ string) ([]subscriptions.PlanSubscription, error) {
				<-c.Done()
				return nil, c.Err()
			},
		}
		t0 := time.Now()
		rep, err := svc.RefreshDuePlansAt(ctx, gw, 10, 2, 40*time.Millisecond, now)
		elapsed := time.Since(t0)
		if err != nil {
			t.Fatalf("RefreshDuePlansAt: %v", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("budget did not bound execution: elapsed=%v", elapsed)
		}
		if rep.Synced != 0 || rep.Deferred != 3 {
			t.Fatalf("expected all 3 deferred on budget deadline, got %+v", rep)
		}
	})

	t.Run("nil_callbacks_and_gateways_return_ErrInvalidInput_without_panic", func(t *testing.T) {
		t.Parallel()
		cfg := subscriptions.DefaultConfig()
		cfg.ProProductID = "prod_pro"
		svc, _ := subscriptions.NewService(cfg)

		if _, err := svc.ReserveCheckoutAt(ctx, "u_nil_cb", "pro", now, nil); !errors.Is(err, subscriptions.ErrInvalidInput) {
			t.Fatalf("nil create err=%v, want ErrInvalidInput", err)
		}
		rec, _ := svc.GetEntitlement(ctx, "u_nil_cb")
		if rec != nil {
			t.Fatalf("nil create must not persist reservation, got %+v", rec)
		}
		if _, err := svc.SyncPlanAt(ctx, "u_nil_gw", nil, now); !errors.Is(err, subscriptions.ErrInvalidInput) {
			t.Fatalf("nil gateway SyncPlanAt err=%v, want ErrInvalidInput", err)
		}
		if _, err := svc.RefreshDuePlansAt(ctx, nil, 10, 1, 0, now); !errors.Is(err, subscriptions.ErrInvalidInput) {
			t.Fatalf("nil gateway RefreshDuePlansAt err=%v, want ErrInvalidInput", err)
		}
	})

	t.Run("malformed_created_checkout_rejected_and_kept_pending", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name string
			co   subscriptions.CreatedCheckout
		}{
			{"empty_all", subscriptions.CreatedCheckout{}},
			{"missing_id", subscriptions.CreatedCheckout{URL: "https://pay.test/x", ExpiresAt: now + 60}},
			{"missing_url", subscriptions.CreatedCheckout{ID: "co_1", ExpiresAt: now + 60}},
			{"zero_expiry", subscriptions.CreatedCheckout{ID: "co_1", URL: "https://pay.test/x", ExpiresAt: 0}},
			{"already_expired", subscriptions.CreatedCheckout{ID: "co_1", URL: "https://pay.test/x", ExpiresAt: now}},
		}
		for _, tc := range cases {
			cfg := subscriptions.DefaultConfig()
			cfg.ProProductID = "prod_pro"
			svc, _ := subscriptions.NewService(cfg)
			_, err := svc.ReserveCheckoutAt(ctx, "u_"+tc.name, "pro", now, func(context.Context) (subscriptions.CreatedCheckout, error) {
				return tc.co, nil
			})
			if !errors.Is(err, subscriptions.ErrCheckoutUncertain) {
				t.Fatalf("%s: err=%v, want ErrCheckoutUncertain", tc.name, err)
			}
			rec, _ := svc.GetEntitlement(ctx, "u_"+tc.name)
			if rec == nil || rec.CheckoutState().State != subscriptions.CheckoutStateReserved || rec.CheckoutID != "" {
				t.Fatalf("%s: expected reserved state retained without invalid session, got %+v", tc.name, rec)
			}
		}
	})

	t.Run("rejection_cleanup_storage_failure_and_canceled_ctx", func(t *testing.T) {
		t.Parallel()
		base := subscriptions.NewMemoryStore()
		cleanupErr := errors.New("disk read-only")
		var calls atomic.Int32
		store := &customDurableStore{
			MemoryStore: base,
			onUpdate: func(c context.Context, userID string, fn func(current *subscriptions.PlanEntitlementRecord) (*subscriptions.PlanEntitlementRecord, error)) (*subscriptions.PlanEntitlementRecord, error) {
				if calls.Add(1) == 2 {
					if c.Err() != nil {
						t.Errorf("cleanup ctx should be detached from canceled caller ctx: %v", c.Err())
					}
					return nil, cleanupErr
				}
				return base.UpdateEntitlement(c, userID, fn)
			},
		}
		cfg := subscriptions.DefaultConfig()
		cfg.ProProductID = "prod_pro"
		cfg.Store = store
		svc, _ := subscriptions.NewService(cfg)

		reqCtx, cancel := context.WithCancel(ctx)
		_, err := svc.ReserveCheckoutAt(reqCtx, "u_rej_fail", "pro", now, func(context.Context) (subscriptions.CreatedCheckout, error) {
			cancel() // Simulate caller canceling while provider returns 4xx rejection.
			return subscriptions.CreatedCheckout{}, &subscriptions.CheckoutCreateError{Kind: subscriptions.CheckoutErrRejected, Reason: "card declined"}
		})
		if !errors.Is(err, subscriptions.ErrStorage) || !errors.Is(err, subscriptions.ErrCheckoutRejected) || !errors.Is(err, cleanupErr) {
			t.Fatalf("expected joined storage+rejection error, got %v", err)
		}
	})

	t.Run("sync_failure_backoff_storage_error_propagated", func(t *testing.T) {
		t.Parallel()
		base := subscriptions.NewMemoryStore()
		storeErr := errors.New("write timeout")
		provErr := errors.New("polar 503")
		store := &customDurableStore{
			MemoryStore: base,
			onUpdate: func(context.Context, string, func(current *subscriptions.PlanEntitlementRecord) (*subscriptions.PlanEntitlementRecord, error)) (*subscriptions.PlanEntitlementRecord, error) {
				return nil, storeErr
			},
		}
		cfg := subscriptions.DefaultConfig()
		cfg.ProProductID = "prod_pro"
		cfg.Store = store
		svc, _ := subscriptions.NewService(cfg)
		_ = base.UpsertEntitlement(ctx, subscriptions.PlanEntitlementRecord{UserID: "u_sfail", Plan: "pro", SubscriptionID: "sub_1"})

		_, err := svc.SyncPlanAt(ctx, "u_sfail", &hookGateway{
			activeFn: func(context.Context, string) ([]subscriptions.PlanSubscription, error) { return nil, provErr },
		}, now)
		if !errors.Is(err, subscriptions.ErrProviderError) || !errors.Is(err, provErr) || !errors.Is(err, subscriptions.ErrStorage) || !errors.Is(err, storeErr) {
			t.Fatalf("expected both provider and storage errors discoverable, got %v", err)
		}
	})

	t.Run("same_tier_resolution_is_order_independent", func(t *testing.T) {
		t.Parallel()
		cfg := subscriptions.DefaultConfig()
		cfg.ProProductID = "prod_pro"
		cat := subscriptions.CatalogFromConfig(&cfg)

		inGrace := subscriptions.PlanSubscription{
			ID: "sub_a_grace", ProductID: "prod_pro", Status: "past_due", CurrentPeriodEnd: now - 10,
		}
		paidLater := subscriptions.PlanSubscription{
			ID: "sub_z_paid", ProductID: "prod_pro", Status: "active", CurrentPeriodEnd: now + 7200,
		}
		paidEarlier := subscriptions.PlanSubscription{
			ID: "sub_b_paid", ProductID: "prod_pro", Status: "active", CurrentPeriodEnd: now + 3600,
		}
		e1 := subscriptions.ResolvePlanEntitlement([]subscriptions.PlanSubscription{inGrace, paidEarlier, paidLater}, cat, 3600, now)
		e2 := subscriptions.ResolvePlanEntitlement([]subscriptions.PlanSubscription{paidLater, paidEarlier, inGrace}, cat, 3600, now)
		if e1 == nil || e2 == nil || e1.SubscriptionID != "sub_z_paid" || e2.SubscriptionID != "sub_z_paid" {
			t.Fatalf("order-dependent resolution: e1=%+v e2=%+v", e1, e2)
		}

		// Deterministic tie-breaker when identical timestamps.
		tieA := subscriptions.PlanSubscription{ID: "sub_1", ProductID: "prod_pro", Status: "active", CurrentPeriodEnd: now + 3600}
		tieB := subscriptions.PlanSubscription{ID: "sub_2", ProductID: "prod_pro", Status: "active", CurrentPeriodEnd: now + 3600}
		t1 := subscriptions.ResolvePlanEntitlement([]subscriptions.PlanSubscription{tieB, tieA}, cat, 3600, now)
		t2 := subscriptions.ResolvePlanEntitlement([]subscriptions.PlanSubscription{tieA, tieB}, cat, 3600, now)
		if t1.SubscriptionID != t2.SubscriptionID || t1.SubscriptionID != "sub_1" {
			t.Fatalf("tie-breaker not deterministic: t1=%+v t2=%+v", t1, t2)
		}
	})

	t.Run("checkout_rejects_unconfigured_product_id", func(t *testing.T) {
		t.Parallel()
		svc, _ := subscriptions.NewService(subscriptions.DefaultConfig()) // No ProductIDs set.
		called := false
		_, err := svc.ReserveCheckoutAt(ctx, "u_noproduct", "pro", now, func(context.Context) (subscriptions.CreatedCheckout, error) {
			called = true
			return subscriptions.CreatedCheckout{ID: "co_1", URL: "https://pay.test/1", ExpiresAt: now + 60}, nil
		})
		if !errors.Is(err, subscriptions.ErrPlanNotConfigured) || called {
			t.Fatalf("expected ErrPlanNotConfigured without calling factory, got err=%v called=%v", err, called)
		}
	})

	t.Run("customer_sync_nil_created_and_timeout", func(t *testing.T) {
		t.Parallel()
		nilGW := &hookCustomerGW{
			createFn: func(context.Context, string, string, string) (*subscriptions.ProviderCustomer, error) {
				return nil, nil
			},
		}
		out := subscriptions.SyncSharedOrgCustomer(ctx, nilGW, true, subscriptions.CustomerSyncUser{ID: "u1", Email: "a@b.com"})
		if out.Status != subscriptions.CustomerSyncFailedIgnored || out.ErrorMessage == "" {
			t.Fatalf("expected FailedIgnored on nil created customer, got %+v", out)
		}

		slowGW := &hookCustomerGW{
			findFn: func(c context.Context, _ string) (*subscriptions.ProviderCustomer, error) {
				<-c.Done()
				return nil, c.Err()
			},
		}
		t0 := time.Now()
		outTimeout := subscriptions.SyncSharedOrgCustomerWithTimeout(ctx, slowGW, true, subscriptions.CustomerSyncUser{ID: "u2", Email: "b@b.com"}, 30*time.Millisecond)
		if outTimeout.Status != subscriptions.CustomerSyncFailedIgnored || time.Since(t0) > 500*time.Millisecond {
			t.Fatalf("expected bounded timeout FailedIgnored, got %+v in %v", outTimeout, time.Since(t0))
		}
	})
}

type hookCustomerGW struct {
	findFn   func(ctx context.Context, email string) (*subscriptions.ProviderCustomer, error)
	createFn func(ctx context.Context, email, externalID, name string) (*subscriptions.ProviderCustomer, error)
	linkFn   func(ctx context.Context, customerID, externalID string) error
}

func (h *hookCustomerGW) FindCustomerByEmail(ctx context.Context, email string) (*subscriptions.ProviderCustomer, error) {
	if h.findFn != nil {
		return h.findFn(ctx, email)
	}
	return nil, nil
}
func (h *hookCustomerGW) CreateCustomer(ctx context.Context, email, externalID, name string) (*subscriptions.ProviderCustomer, error) {
	if h.createFn != nil {
		return h.createFn(ctx, email, externalID, name)
	}
	return nil, nil
}
func (h *hookCustomerGW) LinkExternalID(ctx context.Context, customerID, externalID string) error {
	if h.linkFn != nil {
		return h.linkFn(ctx, customerID, externalID)
	}
	return nil
}

func BenchmarkMemoryStoreConsumeWindowsLargeLiveSet(b *testing.B) {
	for _, liveCount := range []int{4095, 4096, 10000} {
		b.Run(fmt.Sprintf("live_%d", liveCount), func(b *testing.B) {
			store := subscriptions.NewMemoryStore()
			ctx := context.Background()
			now := int64(1_750_000_000)
			for i := range liveCount {
				_, _ = store.ConsumeWindows(ctx, fmt.Sprintf("owner_%d", i), now, []subscriptions.WindowRequest{
					{WindowKind: "minute", DurationSecs: 60, MaxRequests: 1000000},
				})
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, err := store.ConsumeWindows(ctx, "owner_0", now, []subscriptions.WindowRequest{
					{WindowKind: "minute", DurationSecs: 60, MaxRequests: 100000000},
				})
				if err != nil {
					b.Fatalf("ConsumeWindows: %v", err)
				}
			}
		})
	}
}
