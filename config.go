package subscriptions

import (
	"context"
	"fmt"
	"strings"
	"time"
)

const (
	DefaultFreePlanSlug              = "free"
	DefaultGracePeriodSecs     int64 = 7 * 86_400 // 7 days
	DefaultSyncIntervalSecs    int64 = 5 * 60     // 5 minutes
	DefaultMaxSyncBackoffSecs  int64 = 60 * 60    // 1 hour
	DefaultStaleSyncSecs       int64 = 24 * 60 * 60
	DefaultCheckoutReserveTTL  int64 = 2 * 60 * 60
	DefaultCheckoutStaleSecs   int64 = 24 * 60 * 60
	DefaultBillingMinuteLimit  int64 = 30
	DefaultFreeMinuteLimit     int64 = 120
	DefaultFreeDayLimit        int64 = 20_000
	DefaultProMonthlyCents     int64 = 1_200
	DefaultProMinuteLimit      int64 = 300
	DefaultProDayLimit         int64 = 50_000
	DefaultLifetimeCents       int64 = 19_900
	DefaultLifetimeMinuteLimit int64 = 600
	DefaultLifetimeDayLimit    int64 = 150_000
	DefaultEnterpriseCents     int64 = 9_900
	DefaultEnterpriseMinuteLim int64 = 1_200
	DefaultEnterpriseDayLim    int64 = 500_000
)

// Config holds environment-backed settings for the subscriptions package.
type Config struct {
	FreePlan                   string
	GracePeriodSecs            int64
	SyncIntervalSecs           int64
	MaxSyncBackoffSecs         int64
	StaleSyncSecs              int64
	CheckoutReservationTTLSecs int64
	CheckoutStaleSecs          int64
	BillingMinuteLimit         int64

	FreeMinuteLimit int64
	FreeDayLimit    int64

	ProProductID    string
	ProMonthlyCents int64
	ProMinuteLimit  int64
	ProDayLimit     int64

	LifetimeProductID   string
	LifetimePriceCents  int64
	LifetimeMinuteLimit int64
	LifetimeDayLimit    int64

	EnterpriseProductID    string
	EnterpriseMonthlyCents int64
	EnterpriseMinuteLimit  int64
	EnterpriseDayLimit     int64

	// Optional programmatic overrides.
	Catalog                      *PlanCatalog
	Store                        Store
	Now                          func() time.Time
	CancelCheckout               func(ctx context.Context, checkout CreatedCheckout) error
	RequireDurableStore          bool
	AllowMemoryStoreInProduction bool
}

// DefaultConfig returns production defaults matching laravel-rust-subscriptions
// plus built-in lifetime tier support.
func DefaultConfig() Config {
	return Config{
		FreePlan:                   DefaultFreePlanSlug,
		GracePeriodSecs:            DefaultGracePeriodSecs,
		SyncIntervalSecs:           DefaultSyncIntervalSecs,
		MaxSyncBackoffSecs:         DefaultMaxSyncBackoffSecs,
		StaleSyncSecs:              DefaultStaleSyncSecs,
		CheckoutReservationTTLSecs: DefaultCheckoutReserveTTL,
		CheckoutStaleSecs:          DefaultCheckoutStaleSecs,
		BillingMinuteLimit:         DefaultBillingMinuteLimit,
		FreeMinuteLimit:            DefaultFreeMinuteLimit,
		FreeDayLimit:               DefaultFreeDayLimit,
		ProMonthlyCents:            DefaultProMonthlyCents,
		ProMinuteLimit:             DefaultProMinuteLimit,
		ProDayLimit:                DefaultProDayLimit,
		LifetimePriceCents:         DefaultLifetimeCents,
		LifetimeMinuteLimit:        DefaultLifetimeMinuteLimit,
		LifetimeDayLimit:           DefaultLifetimeDayLimit,
		EnterpriseMonthlyCents:     DefaultEnterpriseCents,
		EnterpriseMinuteLimit:      DefaultEnterpriseMinuteLim,
		EnterpriseDayLimit:         DefaultEnterpriseDayLim,
	}
}

// Validate checks timing and quota bounds.
func (c *Config) Validate() error {
	free := strings.TrimSpace(c.FreePlan)
	if len(free) == 0 || len(free) > 64 {
		return wrapError(ErrInvalidConfig, "SUBSCRIPTIONS_FREE_PLAN must be 1..=64 ASCII slug characters", nil)
	}
	for i := 0; i < len(free); i++ {
		b := free[i]
		if !((b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '-' || b == '_') {
			return wrapError(ErrInvalidConfig, "SUBSCRIPTIONS_FREE_PLAN must be 1..=64 ASCII slug characters", nil)
		}
	}
	if c.GracePeriodSecs < 0 {
		return wrapError(ErrInvalidConfig, "SUBSCRIPTIONS_GRACE_PERIOD_SECS must be >= 0", nil)
	}
	if c.SyncIntervalSecs <= 0 {
		return wrapError(ErrInvalidConfig, "SUBSCRIPTIONS_SYNC_INTERVAL_SECS must be > 0", nil)
	}
	if c.MaxSyncBackoffSecs < c.SyncIntervalSecs {
		return wrapError(ErrInvalidConfig, "SUBSCRIPTIONS_MAX_SYNC_BACKOFF_SECS must be >= SUBSCRIPTIONS_SYNC_INTERVAL_SECS", nil)
	}
	if c.StaleSyncSecs <= 0 {
		return wrapError(ErrInvalidConfig, "SUBSCRIPTIONS_STALE_SYNC_SECS must be > 0", nil)
	}
	if c.CheckoutReservationTTLSecs <= 0 {
		return wrapError(ErrInvalidConfig, "SUBSCRIPTIONS_CHECKOUT_RESERVATION_TTL_SECS must be > 0", nil)
	}
	if c.CheckoutStaleSecs <= 0 {
		return wrapError(ErrInvalidConfig, "SUBSCRIPTIONS_CHECKOUT_STALE_SECS must be > 0", nil)
	}
	for name, lim := range map[string]int64{
		"BillingMinuteLimit":  c.BillingMinuteLimit,
		"FreeMinuteLimit":     c.FreeMinuteLimit,
		"FreeDayLimit":        c.FreeDayLimit,
		"ProMinuteLimit":      c.ProMinuteLimit,
		"ProDayLimit":         c.ProDayLimit,
		"LifetimeMinuteLimit": c.LifetimeMinuteLimit,
		"LifetimeDayLimit":    c.LifetimeDayLimit,
		"EnterpriseMinuteLim": c.EnterpriseMinuteLimit,
		"EnterpriseDayLim":    c.EnterpriseDayLimit,
	} {
		if lim <= 0 {
			return wrapError(ErrInvalidConfig, fmt.Sprintf("rate/quota limit %s must be > 0", name), nil)
		}
	}
	return nil
}

// Timings extracts StateMachineTimings from Config.
func (c *Config) Timings() StateMachineTimings {
	return StateMachineTimings{
		GracePeriodSecs:            c.GracePeriodSecs,
		SyncIntervalSecs:           c.SyncIntervalSecs,
		MaxSyncBackoffSecs:         c.MaxSyncBackoffSecs,
		StaleSyncSecs:              c.StaleSyncSecs,
		CheckoutReservationTTLSecs: c.CheckoutReservationTTLSecs,
		CheckoutStaleSecs:          c.CheckoutStaleSecs,
	}
}
