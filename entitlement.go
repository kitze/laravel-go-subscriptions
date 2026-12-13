package subscriptions

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
)

// PlanTier defines quota, rank, and pricing metadata for a free, recurring, or lifetime tier.
type PlanTier struct {
	Slug         string `json:"slug"`
	Name         string `json:"name"`
	Rank         uint32 `json:"rank"`
	ProductID    string `json:"productId,omitempty"`
	MonthlyCents int64  `json:"monthlyCents"`
	MinuteLimit  int64  `json:"minuteLimit"`
	DayLimit     int64  `json:"dayLimit"`
	Lifetime     bool   `json:"lifetime,omitempty"`
}

// NewPlanTier constructs a PlanTier.
func NewPlanTier(slug, name string, rank uint32, minuteLimit, dayLimit int64) PlanTier {
	return PlanTier{
		Slug:        slug,
		Name:        name,
		Rank:        rank,
		MinuteLimit: minuteLimit,
		DayLimit:    dayLimit,
	}
}

func (t PlanTier) WithProductID(id string) PlanTier {
	t.ProductID = strings.TrimSpace(id)
	return t
}

func (t PlanTier) WithMonthlyCents(cents int64) PlanTier {
	t.MonthlyCents = cents
	return t
}

func (t PlanTier) WithLifetime(lifetime bool) PlanTier {
	t.Lifetime = lifetime
	return t
}

// PlanCatalog maps plan slugs and provider product IDs to PlanTier definitions.
// PlanCatalog is safe for concurrent use.
type PlanCatalog struct {
	mu       sync.RWMutex
	freeSlug string
	tiers    map[string]PlanTier
}

// NewCatalog creates a catalog seeded with its fallback free tier.
func NewCatalog(freeTier PlanTier) *PlanCatalog {
	return &PlanCatalog{
		freeSlug: freeTier.Slug,
		tiers: map[string]PlanTier{
			freeTier.Slug: freeTier,
		},
	}
}

// CatalogFromConfig constructs the default free / pro / lifetime / enterprise catalog from Config.
func CatalogFromConfig(cfg *Config) *PlanCatalog {
	freeSlug := strings.TrimSpace(cfg.FreePlan)
	if freeSlug == "" {
		freeSlug = DefaultFreePlanSlug
	}
	cat := NewCatalog(NewPlanTier(freeSlug, "Free", 0, cfg.FreeMinuteLimit, cfg.FreeDayLimit))

	pro := NewPlanTier("pro", "Pro", 10, cfg.ProMinuteLimit, cfg.ProDayLimit).
		WithMonthlyCents(cfg.ProMonthlyCents).
		WithProductID(cfg.ProProductID)
	cat.AddTier(pro)

	lifetime := NewPlanTier("lifetime", "Lifetime", 15, cfg.LifetimeMinuteLimit, cfg.LifetimeDayLimit).
		WithMonthlyCents(cfg.LifetimePriceCents).
		WithProductID(cfg.LifetimeProductID).
		WithLifetime(true)
	cat.AddTier(lifetime)

	ent := NewPlanTier("enterprise", "Enterprise", 20, cfg.EnterpriseMinuteLimit, cfg.EnterpriseDayLimit).
		WithMonthlyCents(cfg.EnterpriseMonthlyCents).
		WithProductID(cfg.EnterpriseProductID)
	cat.AddTier(ent)

	return cat
}

// AddTier inserts or replaces a tier in the catalog and returns the catalog for chaining.
func (c *PlanCatalog) AddTier(tier PlanTier) *PlanCatalog {
	c.mu.Lock()
	if c.tiers == nil {
		c.tiers = make(map[string]PlanTier)
	}
	c.tiers[tier.Slug] = tier
	c.mu.Unlock()
	return c
}

// FreeSlug returns the unsubscribed fallback tier slug.
func (c *PlanCatalog) FreeSlug() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.freeSlug
}

// Tier looks up a tier by slug.
func (c *PlanCatalog) Tier(slug string) (PlanTier, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tiers[slug]
	return t, ok
}

// FreeTier returns the free fallback tier definition.
func (c *PlanCatalog) FreeTier() PlanTier {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.tiers[c.freeSlug]
}

// IsPaidTier reports whether slug is a configured non-free tier.
func (c *PlanCatalog) IsPaidTier(slug string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if slug == c.freeSlug {
		return false
	}
	_, ok := c.tiers[slug]
	return ok
}

// PaidTiersHighestFirst returns all non-free tiers ordered by descending Rank (tie-breaking by slug).
func (c *PlanCatalog) PaidTiersHighestFirst() []PlanTier {
	c.mu.RLock()
	paid := make([]PlanTier, 0, len(c.tiers))
	for _, tier := range c.tiers {
		if tier.Slug != c.freeSlug {
			paid = append(paid, tier)
		}
	}
	c.mu.RUnlock()
	slices.SortFunc(paid, func(a, b PlanTier) int {
		if a.Rank != b.Rank {
			if b.Rank > a.Rank {
				return 1
			}
			return -1
		}
		return strings.Compare(b.Slug, a.Slug)
	})
	return paid
}

// TierForProduct maps a provider productID to its highest-ranked configured paid tier.
func (c *PlanCatalog) TierForProduct(productID string) (PlanTier, bool) {
	for _, tier := range c.PaidTiersHighestFirst() {
		if tier.ProductID != "" && tier.ProductID == productID {
			return tier, true
		}
	}
	return PlanTier{}, false
}

// LimitsFor returns (minuteLimit, dayLimit) for slug, falling back to the free tier.
func (c *PlanCatalog) LimitsFor(slug string) (int64, int64) {
	c.mu.RLock()
	tier, ok := c.tiers[slug]
	if !ok {
		tier = c.tiers[c.freeSlug]
	}
	c.mu.RUnlock()
	return tier.MinuteLimit, tier.DayLimit
}

// StateMachineTimings holds grace, sync, and checkout expiration intervals.
type StateMachineTimings struct {
	GracePeriodSecs            int64
	SyncIntervalSecs           int64
	MaxSyncBackoffSecs         int64
	StaleSyncSecs              int64
	CheckoutReservationTTLSecs int64
	CheckoutStaleSecs          int64
}

// DefaultTimings returns the default StateMachineTimings.
func DefaultTimings() StateMachineTimings {
	return StateMachineTimings{
		GracePeriodSecs:            DefaultGracePeriodSecs,
		SyncIntervalSecs:           DefaultSyncIntervalSecs,
		MaxSyncBackoffSecs:         DefaultMaxSyncBackoffSecs,
		StaleSyncSecs:              DefaultStaleSyncSecs,
		CheckoutReservationTTLSecs: DefaultCheckoutReserveTTL,
		CheckoutStaleSecs:          DefaultCheckoutStaleSecs,
	}
}

// PlanSubscription is a provider-agnostic subscription snapshot observed from Polar/Stripe.
type PlanSubscription struct {
	ID                string `json:"id"`
	ProductID         string `json:"productId"`
	Status            string `json:"status"`
	CurrentPeriodEnd  int64  `json:"currentPeriodEnd"`
	CancelAtPeriodEnd bool   `json:"cancelAtPeriodEnd,omitempty"`
	EndedAt           *int64 `json:"endedAt,omitempty"`
	EndsAt            *int64 `json:"endsAt,omitempty"`
	Amount            *int64 `json:"amount,omitempty"`
	Currency          string `json:"currency,omitempty"`
	Lifetime          bool   `json:"lifetime,omitempty"`
}

// PlanCheckout is a provider-agnostic checkout session snapshot observed during reconciliation.
type PlanCheckout struct {
	ID             string `json:"id"`
	URL            string `json:"url"`
	Status         string `json:"status"`
	ExpiresAt      int64  `json:"expiresAt"`
	SubscriptionID string `json:"subscriptionId,omitempty"`
}

// TrackedKind classifies the result of looking up a previously stored subscription_id.
type TrackedKind int

const (
	TrackedNone TrackedKind = iota
	TrackedMissing
	TrackedFound
)

// TrackedSubscription carries the tracked subscription lookup outcome.
type TrackedSubscription struct {
	Kind         TrackedKind
	Subscription *PlanSubscription
}

// PlanObservation is a complete provider read of one account performed outside any DB transaction.
type PlanObservation struct {
	Active   []PlanSubscription
	Tracked  TrackedSubscription
	Checkout *PlanCheckout
}

// PhaseKind classifies a provider subscription status.
type PhaseKind string

const (
	PhaseEntitled PhaseKind = "entitled"
	PhasePending  PhaseKind = "pending"
	PhaseEnded    PhaseKind = "ended"
	PhaseUnknown  PhaseKind = "unknown"
)

// SubscriptionPhase is the local interpretation of a provider subscription status.
type SubscriptionPhase struct {
	Kind       PhaseKind
	PaidUntil  int64
	GraceUntil int64
	Lifetime   bool
}

// EvaluateSubscriptionPhase maps a provider subscription snapshot into an explicit SubscriptionPhase.
func EvaluateSubscriptionPhase(sub PlanSubscription, gracePeriodSecs, nowSecs int64) SubscriptionPhase {
	if gracePeriodSecs < 0 {
		gracePeriodSecs = 0
	}
	status := strings.TrimSpace(sub.Status)
	if sub.Lifetime || status == "lifetime" {
		switch status {
		case "active", "trialing", "paid", "succeeded", "lifetime":
			return SubscriptionPhase{
				Kind:       PhaseEntitled,
				PaidUntil:  math.MaxInt64,
				GraceUntil: math.MaxInt64,
				Lifetime:   true,
			}
		case "incomplete", "pending":
			return SubscriptionPhase{Kind: PhasePending}
		case "canceled", "unpaid", "incomplete_expired", "refunded", "revoked", "failed":
			return SubscriptionPhase{Kind: PhaseEnded}
		default:
			return SubscriptionPhase{Kind: PhaseUnknown}
		}
	}

	periodEnd := sub.CurrentPeriodEnd
	withGrace := saturatingAdd(periodEnd, gracePeriodSecs)

	switch status {
	case "active", "trialing":
		grace := withGrace
		if sub.CancelAtPeriodEnd {
			grace = periodEnd
		}
		return SubscriptionPhase{Kind: PhaseEntitled, PaidUntil: periodEnd, GraceUntil: grace}
	case "past_due":
		return SubscriptionPhase{Kind: PhaseEntitled, PaidUntil: periodEnd, GraceUntil: withGrace}
	case "canceled":
		end := periodEnd
		if sub.EndedAt != nil {
			end = *sub.EndedAt
		} else if sub.EndsAt != nil {
			end = *sub.EndsAt
		}
		if end > nowSecs {
			return SubscriptionPhase{Kind: PhaseEntitled, PaidUntil: end, GraceUntil: end}
		}
		return SubscriptionPhase{Kind: PhaseEnded}
	case "incomplete":
		return SubscriptionPhase{Kind: PhasePending}
	case "incomplete_expired", "unpaid":
		return SubscriptionPhase{Kind: PhaseEnded}
	default:
		return SubscriptionPhase{Kind: PhaseUnknown}
	}
}

// ResolvedEntitlement is the highest-ranked active paid subscription resolved from observations.
type ResolvedEntitlement struct {
	Plan           string
	PaidUntil      int64
	GraceUntil     int64
	Lifetime       bool
	PaidAmount     *int64
	PaidCurrency   string
	SubscriptionID string
}

func betterResolvedCandidate(cand, best *ResolvedEntitlement, nowSecs int64) bool {
	if best == nil {
		return true
	}
	if cand.Lifetime != best.Lifetime {
		return cand.Lifetime
	}
	candPaid := cand.PaidUntil > nowSecs
	bestPaid := best.PaidUntil > nowSecs
	if candPaid != bestPaid {
		return candPaid
	}
	if cand.PaidUntil != best.PaidUntil {
		return cand.PaidUntil > best.PaidUntil
	}
	if cand.GraceUntil != best.GraceUntil {
		return cand.GraceUntil > best.GraceUntil
	}
	return cand.SubscriptionID < best.SubscriptionID
}

// ResolvePlanEntitlement selects the highest-rank entitled tier among subs whose grace_until > nowSecs.
func ResolvePlanEntitlement(subs []PlanSubscription, catalog *PlanCatalog, gracePeriodSecs, nowSecs int64) *ResolvedEntitlement {
	for _, tier := range catalog.PaidTiersHighestFirst() {
		if tier.ProductID == "" {
			continue
		}
		var best *ResolvedEntitlement
		for _, sub := range subs {
			if sub.ProductID != tier.ProductID {
				continue
			}
			effectiveSub := sub
			if tier.Lifetime {
				effectiveSub.Lifetime = true
			}
			phase := EvaluateSubscriptionPhase(effectiveSub, gracePeriodSecs, nowSecs)
			if phase.Kind == PhaseEntitled && (phase.Lifetime || phase.GraceUntil > nowSecs) {
				var amt *int64
				if sub.Amount != nil {
					v := *sub.Amount
					amt = &v
				}
				cand := &ResolvedEntitlement{
					Plan:           tier.Slug,
					PaidUntil:      phase.PaidUntil,
					GraceUntil:     phase.GraceUntil,
					Lifetime:       phase.Lifetime,
					PaidAmount:     amt,
					PaidCurrency:   sub.Currency,
					SubscriptionID: sub.ID,
				}
				if betterResolvedCandidate(cand, best, nowSecs) {
					best = cand
				}
			}
		}
		if best != nil {
			return best
		}
	}
	return nil
}

// HasUsageSubscription reports whether subs has an active unexpired subscription for productID.
func HasUsageSubscription(subs []PlanSubscription, productID string, nowSecs int64) bool {
	pid := strings.TrimSpace(productID)
	if pid == "" {
		return false
	}
	for _, sub := range subs {
		if sub.ProductID == pid && sub.Status == "active" && (sub.Lifetime || sub.CurrentPeriodEnd > nowSecs) {
			return true
		}
	}
	return false
}

// CheckoutStateKind represents the explicit checkout lifecycle: none -> reserved -> open -> active.
type CheckoutStateKind string

const (
	CheckoutStateNone     CheckoutStateKind = "none"
	CheckoutStateReserved CheckoutStateKind = "reserved"
	CheckoutStateOpen     CheckoutStateKind = "open"
	CheckoutStateActive   CheckoutStateKind = "active"
)

// CheckoutLifecycleState is the derived checkout state for a PlanEntitlementRecord.
type CheckoutLifecycleState struct {
	State          CheckoutStateKind `json:"state"`
	SubscriptionID string            `json:"subscriptionId,omitempty"`
	CheckoutID     string            `json:"checkoutId,omitempty"`
	URL            string            `json:"url,omitempty"`
	Plan           string            `json:"plan,omitempty"`
	ExpiresAt      *int64            `json:"expiresAt,omitempty"`
	PendingAt      *int64            `json:"pendingAt,omitempty"`
}

// PlanEntitlementRecord is the persisted entitlement row for one user/account.
type PlanEntitlementRecord struct {
	UserID                string   `json:"userId"`
	Plan                  string   `json:"plan"`
	Lifetime              bool     `json:"lifetime,omitempty"`
	PaidUntil             *int64   `json:"paidUntil,omitempty"`
	GraceUntil            *int64   `json:"graceUntil,omitempty"`
	PaidAmount            *int64   `json:"paidAmount,omitempty"`
	PaidCurrency          string   `json:"paidCurrency,omitempty"`
	SubscriptionID        string   `json:"subscriptionId,omitempty"`
	CheckoutID            string   `json:"checkoutId,omitempty"`
	CheckoutPlan          string   `json:"checkoutPlan,omitempty"`
	CheckoutURL           string   `json:"checkoutUrl,omitempty"`
	CheckoutExpiresAt     *int64   `json:"checkoutExpiresAt,omitempty"`
	CheckoutPendingAt     *int64   `json:"checkoutPendingAt,omitempty"`
	CheckoutReservationID string   `json:"checkoutReservationId,omitempty"`
	OrphanedCheckoutIDs   []string `json:"orphanedCheckoutIds,omitempty"`
	SyncedAt              *int64   `json:"syncedAt,omitempty"`
	SyncFailures          int32    `json:"syncFailures"`
	SyncFailedAt          *int64   `json:"syncFailedAt,omitempty"`
	SyncError             string   `json:"syncError,omitempty"`
	NextSyncAt            *int64   `json:"nextSyncAt,omitempty"`
}

// NewFreeRecord returns an empty free-tier PlanEntitlementRecord for userID.
func NewFreeRecord(userID string) PlanEntitlementRecord {
	return PlanEntitlementRecord{UserID: userID, Plan: DefaultFreePlanSlug}
}

// NewPlanRecord returns a PlanEntitlementRecord initialized with plan.
func NewPlanRecord(userID, plan string) PlanEntitlementRecord {
	return PlanEntitlementRecord{UserID: userID, Plan: plan}
}

func cloneRecord(r PlanEntitlementRecord) PlanEntitlementRecord {
	out := r
	out.PaidUntil = cloneInt64Ptr(r.PaidUntil)
	out.GraceUntil = cloneInt64Ptr(r.GraceUntil)
	out.PaidAmount = cloneInt64Ptr(r.PaidAmount)
	out.CheckoutExpiresAt = cloneInt64Ptr(r.CheckoutExpiresAt)
	out.CheckoutPendingAt = cloneInt64Ptr(r.CheckoutPendingAt)
	out.OrphanedCheckoutIDs = slices.Clone(r.OrphanedCheckoutIDs)
	out.SyncedAt = cloneInt64Ptr(r.SyncedAt)
	out.SyncFailedAt = cloneInt64Ptr(r.SyncFailedAt)
	out.NextSyncAt = cloneInt64Ptr(r.NextSyncAt)
	return out
}

func cloneInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// CheckoutState derives the current checkout lifecycle state.
func (r *PlanEntitlementRecord) CheckoutState() CheckoutLifecycleState {
	if r.SubscriptionID != "" {
		return CheckoutLifecycleState{State: CheckoutStateActive, SubscriptionID: r.SubscriptionID}
	}
	if r.CheckoutID != "" {
		return CheckoutLifecycleState{
			State:      CheckoutStateOpen,
			CheckoutID: r.CheckoutID,
			URL:        r.CheckoutURL,
			Plan:       r.CheckoutPlan,
			ExpiresAt:  cloneInt64Ptr(r.CheckoutExpiresAt),
		}
	}
	if r.CheckoutPendingAt != nil {
		return CheckoutLifecycleState{
			State:     CheckoutStateReserved,
			PendingAt: cloneInt64Ptr(r.CheckoutPendingAt),
			Plan:      r.CheckoutPlan,
		}
	}
	return CheckoutLifecycleState{State: CheckoutStateNone}
}

// EntitlementKind classifies effective runtime access for an account.
type EntitlementKind string

const (
	StateFree     EntitlementKind = "free"
	StatePaid     EntitlementKind = "paid"
	StateGrace    EntitlementKind = "grace"
	StateLifetime EntitlementKind = "lifetime"
)

// EntitlementState represents effective runtime access for a user.
// Sync freshness is deliberately excluded: a provider outage never downgrades paying customers.
type EntitlementState struct {
	Kind  EntitlementKind `json:"kind"`
	Plan  string          `json:"plan,omitempty"`
	Until int64           `json:"until,omitempty"`
}

// IsPaidOrGrace reports whether the user has paid, lifetime, or grace-period access.
func (s EntitlementState) IsPaidOrGrace() bool {
	return s.Kind != StateFree
}

// IsLifetime reports whether the user holds a non-expiring lifetime entitlement.
func (s EntitlementState) IsLifetime() bool {
	return s.Kind == StateLifetime
}

// IsInGrace reports whether access is currently sustained by the outage/dunning grace period.
func (s EntitlementState) IsInGrace() bool {
	return s.Kind == StateGrace
}

// PlanSlug returns the active plan slug, falling back to freeSlug when Free.
func (s EntitlementState) PlanSlug(freeSlug string) string {
	if s.Kind == StateFree || s.Plan == "" {
		return freeSlug
	}
	return s.Plan
}

// EvaluateEntitlement computes effective runtime access from a stored PlanEntitlementRecord.
func EvaluateEntitlement(access *PlanEntitlementRecord, catalog *PlanCatalog, nowSecs int64) EntitlementState {
	if access == nil {
		return EntitlementState{Kind: StateFree, Plan: catalog.FreeSlug()}
	}
	if !catalog.IsPaidTier(access.Plan) {
		return EntitlementState{Kind: StateFree, Plan: catalog.FreeSlug()}
	}
	tier, _ := catalog.Tier(access.Plan)
	if access.Lifetime || tier.Lifetime {
		return EntitlementState{Kind: StateLifetime, Plan: access.Plan}
	}
	if access.PaidUntil == nil {
		return EntitlementState{Kind: StateFree, Plan: catalog.FreeSlug()}
	}
	if *access.PaidUntil > nowSecs {
		return EntitlementState{Kind: StatePaid, Plan: access.Plan, Until: *access.PaidUntil}
	}
	if access.GraceUntil != nil && *access.GraceUntil > nowSecs {
		return EntitlementState{Kind: StateGrace, Plan: access.Plan, Until: *access.GraceUntil}
	}
	return EntitlementState{Kind: StateFree, Plan: catalog.FreeSlug()}
}

// ActivePlanSlug returns the active plan slug for access at nowSecs.
func ActivePlanSlug(access *PlanEntitlementRecord, catalog *PlanCatalog, nowSecs int64) string {
	return EvaluateEntitlement(access, catalog, nowSecs).PlanSlug(catalog.FreeSlug())
}

// FieldOp controls tri-state updates in EntitlementPatch.
type FieldOp uint8

const (
	FieldKeep FieldOp = iota
	FieldSet
	FieldClear
)

// FieldPatch applies keep/set/clear semantics to an optional field.
type FieldPatch[T any] struct {
	Op    FieldOp
	Value T
}

func KeepField[T any]() FieldPatch[T]   { return FieldPatch[T]{Op: FieldKeep} }
func SetField[T any](v T) FieldPatch[T] { return FieldPatch[T]{Op: FieldSet, Value: v} }
func ClearField[T any]() FieldPatch[T]  { return FieldPatch[T]{Op: FieldClear} }

func PatchFromInt64Ptr(v *int64) FieldPatch[int64] {
	if v == nil {
		return ClearField[int64]()
	}
	return SetField(*v)
}

func PatchFromString(v string) FieldPatch[string] {
	if v == "" {
		return ClearField[string]()
	}
	return SetField(v)
}

// EntitlementPatch is an atomic state transition emitted by NextEntitlementPatch.
type EntitlementPatch struct {
	Plan                  *string
	Lifetime              *bool
	PaidUntil             FieldPatch[int64]
	GraceUntil            FieldPatch[int64]
	PaidAmount            FieldPatch[int64]
	PaidCurrency          FieldPatch[string]
	SubscriptionID        FieldPatch[string]
	CheckoutID            FieldPatch[string]
	CheckoutPlan          FieldPatch[string]
	CheckoutURL           FieldPatch[string]
	CheckoutExpiresAt     FieldPatch[int64]
	CheckoutPendingAt     FieldPatch[int64]
	CheckoutReservationID FieldPatch[string]
	SyncedAt              FieldPatch[int64]
	SyncFailures          *int32
	SyncFailedAt          FieldPatch[int64]
	SyncError             FieldPatch[string]
	NextSyncAt            FieldPatch[int64]
}

func (p *EntitlementPatch) clearCheckout() {
	p.CheckoutExpiresAt = ClearField[int64]()
	p.CheckoutID = ClearField[string]()
	p.CheckoutPendingAt = ClearField[int64]()
	p.CheckoutPlan = ClearField[string]()
	p.CheckoutURL = ClearField[string]()
	p.CheckoutReservationID = ClearField[string]()
}

func (p *EntitlementPatch) setFree(freeSlug string) {
	slug := freeSlug
	lt := false
	p.Plan = &slug
	p.Lifetime = &lt
	p.PaidUntil = ClearField[int64]()
	p.GraceUntil = ClearField[int64]()
	p.PaidAmount = ClearField[int64]()
	p.PaidCurrency = ClearField[string]()
	p.SubscriptionID = ClearField[string]()
}

// ApplyPatch applies patch in-memory and returns the updated PlanEntitlementRecord.
func (r PlanEntitlementRecord) ApplyPatch(patch EntitlementPatch) PlanEntitlementRecord {
	next := cloneRecord(r)
	if patch.Plan != nil {
		next.Plan = *patch.Plan
	}
	if patch.Lifetime != nil {
		next.Lifetime = *patch.Lifetime
	}
	applyInt64Patch(&next.PaidUntil, patch.PaidUntil)
	applyInt64Patch(&next.GraceUntil, patch.GraceUntil)
	applyInt64Patch(&next.PaidAmount, patch.PaidAmount)
	applyStringPatch(&next.PaidCurrency, patch.PaidCurrency)
	applyStringPatch(&next.SubscriptionID, patch.SubscriptionID)
	applyStringPatch(&next.CheckoutID, patch.CheckoutID)
	applyStringPatch(&next.CheckoutPlan, patch.CheckoutPlan)
	applyStringPatch(&next.CheckoutURL, patch.CheckoutURL)
	applyInt64Patch(&next.CheckoutExpiresAt, patch.CheckoutExpiresAt)
	applyInt64Patch(&next.CheckoutPendingAt, patch.CheckoutPendingAt)
	applyStringPatch(&next.CheckoutReservationID, patch.CheckoutReservationID)
	applyInt64Patch(&next.SyncedAt, patch.SyncedAt)
	if patch.SyncFailures != nil {
		next.SyncFailures = *patch.SyncFailures
	}
	applyInt64Patch(&next.SyncFailedAt, patch.SyncFailedAt)
	applyStringPatch(&next.SyncError, patch.SyncError)
	applyInt64Patch(&next.NextSyncAt, patch.NextSyncAt)
	return next
}

func applyInt64Patch(dst **int64, fp FieldPatch[int64]) {
	switch fp.Op {
	case FieldSet:
		v := fp.Value
		*dst = &v
	case FieldClear:
		*dst = nil
	}
}

func applyStringPatch(dst *string, fp FieldPatch[string]) {
	switch fp.Op {
	case FieldSet:
		*dst = fp.Value
	case FieldClear:
		*dst = ""
	}
}

type subOutcomeKind int

const (
	subOutcomeEntitled subOutcomeKind = iota
	subOutcomeEnded
	subOutcomeKeep
)

type subOutcome struct {
	kind        subOutcomeKind
	entitlement *ResolvedEntitlement
	warning     string
}

func evaluateSubscriptionOutcome(
	previous *PlanEntitlementRecord,
	observed PlanObservation,
	catalog *PlanCatalog,
	gracePeriodSecs int64,
	nowSecs int64,
) subOutcome {
	switch observed.Tracked.Kind {
	case TrackedMissing:
		if ent := ResolvePlanEntitlement(observed.Active, catalog, gracePeriodSecs, nowSecs); ent != nil {
			return subOutcome{kind: subOutcomeEntitled, entitlement: ent}
		}
		isExistingSub := previous != nil && previous.SubscriptionID != ""
		if !isExistingSub && observed.Checkout != nil && observed.Checkout.SubscriptionID != "" {
			return subOutcome{
				kind:    subOutcomeKeep,
				warning: "Newly created subscription not yet visible in billing provider",
			}
		}
		warning := "Tracked subscription not found in billing provider"
		if EvaluateEntitlement(previous, catalog, nowSecs).Kind == StateFree {
			return subOutcome{kind: subOutcomeEnded, warning: warning}
		}
		return subOutcome{kind: subOutcomeKeep, warning: warning}

	case TrackedFound:
		all := make([]PlanSubscription, 0, len(observed.Active)+1)
		all = append(all, observed.Active...)
		if observed.Tracked.Subscription != nil {
			all = append(all, *observed.Tracked.Subscription)
		}
		if ent := ResolvePlanEntitlement(all, catalog, gracePeriodSecs, nowSecs); ent != nil {
			return subOutcome{kind: subOutcomeEntitled, entitlement: ent}
		}
		if observed.Tracked.Subscription != nil {
			trackedSub := *observed.Tracked.Subscription
			if tier, ok := catalog.TierForProduct(trackedSub.ProductID); ok && tier.Lifetime {
				trackedSub.Lifetime = true
			}
			phase := EvaluateSubscriptionPhase(trackedSub, gracePeriodSecs, nowSecs)
			switch phase.Kind {
			case PhaseEnded:
				return subOutcome{kind: subOutcomeEnded}
			case PhaseEntitled:
				if !phase.Lifetime && phase.GraceUntil <= nowSecs {
					return subOutcome{kind: subOutcomeEnded}
				}
			case PhaseUnknown:
				return subOutcome{
					kind:    subOutcomeKeep,
					warning: fmt.Sprintf("Unknown subscription status %s", observed.Tracked.Subscription.Status),
				}
			}
		}
		return subOutcome{kind: subOutcomeKeep}

	default:
		if ent := ResolvePlanEntitlement(observed.Active, catalog, gracePeriodSecs, nowSecs); ent != nil {
			return subOutcome{kind: subOutcomeEntitled, entitlement: ent}
		}
		return subOutcome{kind: subOutcomeKeep}
	}
}

// NextEntitlementPatch computes the single authoritative state transition after a provider read.
// Returns nil when there was no previous row and no new entitlement to record.
func NextEntitlementPatch(
	previous *PlanEntitlementRecord,
	observed PlanObservation,
	catalog *PlanCatalog,
	timings StateMachineTimings,
	nowSecs int64,
) *EntitlementPatch {
	outcome := evaluateSubscriptionOutcome(previous, observed, catalog, timings.GracePeriodSecs, nowSecs)
	if previous == nil && outcome.kind != subOutcomeEntitled {
		return nil
	}

	var syncErr FieldPatch[string]
	if outcome.kind == subOutcomeEntitled {
		syncErr = ClearField[string]()
	} else {
		syncErr = PatchFromString(outcome.warning)
	}

	zero := int32(0)
	patch := EntitlementPatch{
		SyncedAt:     SetField(nowSecs),
		SyncFailures: &zero,
		SyncFailedAt: ClearField[int64](),
		SyncError:    syncErr,
		NextSyncAt:   SetField(saturatingAdd(nowSecs, timings.SyncIntervalSecs)),
	}

	switch outcome.kind {
	case subOutcomeEntitled:
		ent := outcome.entitlement
		plan := ent.Plan
		lt := ent.Lifetime
		patch.Plan = &plan
		patch.Lifetime = &lt
		if ent.Lifetime {
			patch.PaidUntil = ClearField[int64]()
			patch.GraceUntil = ClearField[int64]()
		} else {
			patch.PaidUntil = SetField(ent.PaidUntil)
			patch.GraceUntil = SetField(ent.GraceUntil)
		}
		patch.PaidAmount = PatchFromInt64Ptr(ent.PaidAmount)
		patch.PaidCurrency = PatchFromString(ent.PaidCurrency)
		patch.SubscriptionID = SetField(ent.SubscriptionID)
	case subOutcomeEnded:
		patch.setFree(catalog.FreeSlug())
	}

	if outcome.kind != subOutcomeKeep {
		patch.clearCheckout()
		return &patch
	}

	if observed.Checkout == nil {
		if previous != nil {
			if previous.CheckoutID == "" && previous.CheckoutPendingAt != nil {
				if *previous.CheckoutPendingAt < saturatingSub(nowSecs, timings.CheckoutReservationTTLSecs) {
					patch.clearCheckout()
				}
			} else if previous.CheckoutID != "" {
				// Authoritative provider lookup returned nil for a previously open checkout:
				// clear once past CheckoutStaleSecs so the account is never permanently blocked.
				staleCutoff := saturatingSub(nowSecs, timings.CheckoutStaleSecs)
				if (previous.CheckoutExpiresAt != nil && *previous.CheckoutExpiresAt < staleCutoff) ||
					(previous.CheckoutExpiresAt == nil && previous.CheckoutPendingAt != nil && *previous.CheckoutPendingAt < staleCutoff) {
					patch.clearCheckout()
				}
			}
		}
	} else {
		co := observed.Checkout
		if co.SubscriptionID != "" {
			// Subscription is still pending (e.g. incomplete) or awaiting provider visibility:
			// preserve checkout metadata until activation or recovery deadline rather than
			// prematurely reporting CheckoutStateActive and losing the checkout URL.
			staleCutoff := saturatingSub(nowSecs, timings.CheckoutStaleSecs)
			stale := (co.ExpiresAt > 0 && co.ExpiresAt < staleCutoff) ||
				(co.ExpiresAt == 0 && previous != nil && previous.CheckoutPendingAt != nil && *previous.CheckoutPendingAt < staleCutoff)
			terminalMissing := observed.Tracked.Kind == TrackedMissing && (co.Status == "expired" || co.Status == "failed")
			if stale || terminalMissing {
				patch.clearCheckout()
			} else {
				if co.ID != "" {
					patch.CheckoutID = SetField(co.ID)
				}
				if co.URL != "" {
					patch.CheckoutURL = SetField(co.URL)
				}
				if co.ExpiresAt > 0 {
					patch.CheckoutExpiresAt = SetField(co.ExpiresAt)
				}
			}
		} else {
			stale := co.ExpiresAt < saturatingSub(nowSecs, timings.CheckoutStaleSecs)
			terminal := co.Status == "expired" || co.Status == "failed"
			if stale || terminal {
				patch.clearCheckout()
			} else {
				patch.CheckoutExpiresAt = SetField(co.ExpiresAt)
				patch.CheckoutID = SetField(co.ID)
				patch.CheckoutURL = SetField(co.URL)
			}
		}
	}

	return &patch
}

// SyncBackoffSecs computes exponential sync retry backoff clamped to [base, max].
func SyncBackoffSecs(failures int32, baseIntervalSecs, maxBackoffSecs int64) int64 {
	base := max(baseIntervalSecs, int64(1))
	maxDelay := max(maxBackoffSecs, base)
	clamped := failures
	if clamped < 1 {
		clamped = 1
	}
	if clamped > 10 {
		clamped = 10
	}
	shift := uint(clamped - 1)
	mult := int64(1) << shift
	// Guard overflow.
	if base > maxDelay/mult {
		return maxDelay
	}
	val := base * mult
	if val > maxDelay {
		return maxDelay
	}
	return val
}

// IsSyncStale returns true when an account with a subscription or active checkout has not synced
// cleanly within staleAfterSecs. Useful for monitoring; NEVER revokes paid access.
func IsSyncStale(access *PlanEntitlementRecord, nowSecs, staleAfterSecs int64) bool {
	if access == nil {
		return false
	}
	needsSync := access.SubscriptionID != "" || access.CheckoutID != "" || access.CheckoutPendingAt != nil
	if !needsSync {
		return false
	}
	if access.SyncedAt == nil {
		return true
	}
	if staleAfterSecs < 0 {
		staleAfterSecs = 0
	}
	return saturatingSub(nowSecs, *access.SyncedAt) > staleAfterSecs
}

// ClearSyncErrorPatch builds an EntitlementPatch resetting sync errors and scheduling immediate sync.
func ClearSyncErrorPatch(nowSecs int64) EntitlementPatch {
	zero := int32(0)
	return EntitlementPatch{
		SyncFailures: &zero,
		SyncFailedAt: ClearField[int64](),
		SyncError:    ClearField[string](),
		NextSyncAt:   SetField(nowSecs),
	}
}

func saturatingAdd(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

func saturatingSub(a, b int64) int64 {
	if b < 0 && a > math.MaxInt64+b {
		return math.MaxInt64
	}
	if b > 0 && a < math.MinInt64+b {
		return math.MinInt64
	}
	return a - b
}
