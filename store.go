package subscriptions

import (
	"context"
	"math"
	"slices"
	"sync"
)

// WindowRequest describes one fixed window to consume atomically.
type WindowRequest struct {
	WindowKind   string
	DurationSecs int64
	MaxRequests  int64
}

// Store persists entitlements, fixed-window account quotas, and daily UTC usage records.
// Implementations must be concurrency-safe.
type Store interface {
	GetEntitlement(ctx context.Context, userID string) (*PlanEntitlementRecord, error)
	UpsertEntitlement(ctx context.Context, record PlanEntitlementRecord) error
	// UpdateEntitlement atomically reads and transforms a user's entitlement record.
	// If fn returns (nil, nil), no write occurs.
	UpdateEntitlement(ctx context.Context, userID string, fn func(current *PlanEntitlementRecord) (*PlanEntitlementRecord, error)) (*PlanEntitlementRecord, error)
	ListDueUserIDs(ctx context.Context, nowSecs int64, limit int) ([]string, error)
	// ConsumeWindows atomically consumes 1 request across all requested windows.
	// If any window is exceeded, NONE of the windows are incremented and ErrRateLimitExceeded is returned.
	ConsumeWindows(ctx context.Context, ownerID string, nowSecs int64, windows []WindowRequest) ([]WindowLimitOutcome, error)
	// ConsumeDataLimit reads the active entitlement and atomically consumes both minute & day limits.
	ConsumeDataLimit(ctx context.Context, ownerID string, catalog *PlanCatalog, nowSecs int64) (AccountLimitOutcome, error)
	RecordDailyUsage(ctx context.Context, ownerID, utcDate string, requestsDelta, unitsDelta int64) (DailyUsageRecord, error)
	GetDailyUsage(ctx context.Context, ownerID, utcDate string) (DailyUsageRecord, error)
}

type windowState struct {
	windowStart int64
	resetAt     int64
	count       int64
}

// MemoryStore is a concurrency-safe in-memory Store implementation suitable for tests and single-node apps.
type MemoryStore struct {
	mu                  sync.Mutex
	entitlements        map[string]PlanEntitlementRecord
	windows             map[string]windowState
	dailyUsage          map[string]DailyUsageRecord
	nextWindowPrune     int64
	hasWindowPrune      bool
	nextWindowPruneSize int
}

// NewMemoryStore creates a fresh in-memory Store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		entitlements: make(map[string]PlanEntitlementRecord),
		windows:      make(map[string]windowState),
		dailyUsage:   make(map[string]DailyUsageRecord),
	}
}

func (m *MemoryStore) GetEntitlement(_ context.Context, userID string) (*PlanEntitlementRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.entitlements[userID]
	if !ok {
		return nil, nil
	}
	cp := cloneRecord(rec)
	return &cp, nil
}

func (m *MemoryStore) UpsertEntitlement(_ context.Context, record PlanEntitlementRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entitlements[record.UserID] = cloneRecord(record)
	return nil
}

func (m *MemoryStore) UpdateEntitlement(_ context.Context, userID string, fn func(current *PlanEntitlementRecord) (*PlanEntitlementRecord, error)) (*PlanEntitlementRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var current *PlanEntitlementRecord
	if rec, ok := m.entitlements[userID]; ok {
		cp := cloneRecord(rec)
		current = &cp
	}
	next, err := fn(current)
	if err != nil {
		return nil, err
	}
	if next == nil {
		return current, nil
	}
	m.entitlements[userID] = cloneRecord(*next)
	cp := cloneRecord(*next)
	return &cp, nil
}

func (m *MemoryStore) ListDueUserIDs(_ context.Context, nowSecs int64, limit int) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var candidates []PlanEntitlementRecord
	for _, rec := range m.entitlements {
		active := rec.SubscriptionID != "" || rec.CheckoutPendingAt != nil || rec.CheckoutID != "" || len(rec.OrphanedCheckoutIDs) > 0
		due := rec.NextSyncAt == nil || *rec.NextSyncAt <= nowSecs
		if active && due {
			candidates = append(candidates, rec)
		}
	}
	slices.SortFunc(candidates, func(a, b PlanEntitlementRecord) int {
		if cmp := compareOptInt64(a.NextSyncAt, b.NextSyncAt); cmp != 0 {
			return cmp
		}
		if cmp := compareOptInt64(a.SyncedAt, b.SyncedAt); cmp != 0 {
			return cmp
		}
		if a.UserID < b.UserID {
			return -1
		}
		if a.UserID > b.UserID {
			return 1
		}
		return 0
	})
	if len(candidates) > limit {
		candidates = candidates[:limit]
	}
	out := make([]string, len(candidates))
	for i, c := range candidates {
		out[i] = c.UserID
	}
	return out, nil
}

func compareOptInt64(a, b *int64) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}
	if *a < *b {
		return -1
	}
	if *a > *b {
		return 1
	}
	return 0
}

func (m *MemoryStore) ConsumeWindows(_ context.Context, ownerID string, nowSecs int64, windows []WindowRequest) ([]WindowLimitOutcome, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.consumeWindowsLocked(ownerID, nowSecs, windows)
}

func (m *MemoryStore) ConsumeDataLimit(_ context.Context, ownerID string, catalog *PlanCatalog, nowSecs int64) (AccountLimitOutcome, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var access *PlanEntitlementRecord
	if rec, ok := m.entitlements[ownerID]; ok {
		cp := cloneRecord(rec)
		access = &cp
	}
	plan := ActivePlanSlug(access, catalog, nowSecs)
	minLimit, dayLimit := catalog.LimitsFor(plan)
	outcomes, err := m.consumeWindowsLocked(ownerID, nowSecs, []WindowRequest{
		{WindowKind: WindowKindMinute, DurationSecs: MinuteWindowSecs, MaxRequests: minLimit},
		{WindowKind: WindowKindDay, DurationSecs: DayWindowSecs, MaxRequests: dayLimit},
	})
	if err != nil {
		return AccountLimitOutcome{}, err
	}
	return AccountLimitOutcome{Plan: plan, Windows: outcomes}, nil
}

func (m *MemoryStore) consumeWindowsLocked(ownerID string, nowSecs int64, windows []WindowRequest) ([]WindowLimitOutcome, error) {
	// Opportunistically prune expired quota buckets so idle owners never leak memory indefinitely,
	// using an adaptive size watermark so >4096 live windows never degenerate into full-map scans per call.
	pruneSize := m.nextWindowPruneSize
	if pruneSize <= 0 {
		pruneSize = 4096
	}
	if len(m.windows) > 0 && (!m.hasWindowPrune || nowSecs >= m.nextWindowPrune || len(m.windows) >= pruneSize) {
		for k, st := range m.windows {
			if st.resetAt > 0 && st.resetAt <= nowSecs {
				delete(m.windows, k)
			}
		}
		m.nextWindowPrune = saturatingAdd(nowSecs, MinuteWindowSecs)
		m.hasWindowPrune = true
		nextSize := len(m.windows) * 2
		if nextSize < 4096 {
			nextSize = 4096
		}
		m.nextWindowPruneSize = nextSize
	}

	// Phase 1: check all windows before mutating any so a rejected day cap never burns the minute cap.
	type planned struct {
		key         string
		windowKind  string
		limit       int64
		windowStart int64
		resetAt     int64
		nextCount   int64
	}
	planList := make([]planned, 0, len(windows))
	for _, w := range windows {
		if w.DurationSecs <= 0 {
			return nil, wrapError(ErrInvalidInput, "duration_secs must be > 0", nil)
		}
		if w.MaxRequests <= 0 {
			return nil, wrapError(ErrInvalidInput, "max_requests must be > 0", nil)
		}
		key := ownerID + ":" + w.WindowKind
		start, resetAt := AlignWindow(nowSecs, w.DurationSecs)
		cur, exists := m.windows[key]
		nextCount := int64(1)
		if exists && cur.windowStart >= start {
			// Never move a live window backward on slightly out-of-order request timestamps.
			if cur.windowStart > start {
				start = cur.windowStart
				resetAt = saturatingAdd(start, w.DurationSecs)
			}
			if cur.count >= w.MaxRequests {
				return nil, rateLimitError(w.WindowKind, w.MaxRequests, resetAt, nowSecs)
			}
			nextCount = cur.count + 1
		}
		planList = append(planList, planned{
			key:         key,
			windowKind:  w.WindowKind,
			limit:       w.MaxRequests,
			windowStart: start,
			resetAt:     resetAt,
			nextCount:   nextCount,
		})
	}

	// Phase 2: commit all updates atomically under lock.
	outcomes := make([]WindowLimitOutcome, len(planList))
	for i, p := range planList {
		m.windows[p.key] = windowState{windowStart: p.windowStart, resetAt: p.resetAt, count: p.nextCount}
		rem := p.limit - p.nextCount
		if rem < 0 {
			rem = 0
		}
		outcomes[i] = WindowLimitOutcome{
			WindowKind:  p.windowKind,
			Count:       p.nextCount,
			Limit:       p.limit,
			Remaining:   rem,
			WindowStart: p.windowStart,
			ResetAt:     p.resetAt,
		}
	}
	return outcomes, nil
}

func (m *MemoryStore) RecordDailyUsage(_ context.Context, ownerID, utcDate string, requestsDelta, unitsDelta int64) (DailyUsageRecord, error) {
	if requestsDelta < 0 || unitsDelta < 0 {
		return DailyUsageRecord{}, wrapError(ErrInvalidInput, "usage deltas must be >= 0", nil)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := ownerID + ":" + utcDate
	rec := m.dailyUsage[key]
	if requestsDelta > math.MaxInt64-rec.Requests || unitsDelta > math.MaxInt64-rec.Units {
		return DailyUsageRecord{}, wrapError(ErrInvalidInput, "daily usage total would overflow int64", nil)
	}
	rec.OwnerID = ownerID
	rec.UTCDate = utcDate
	rec.Requests += requestsDelta
	rec.Units += unitsDelta
	m.dailyUsage[key] = rec
	return rec, nil
}

func (m *MemoryStore) GetDailyUsage(_ context.Context, ownerID, utcDate string) (DailyUsageRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := ownerID + ":" + utcDate
	if rec, ok := m.dailyUsage[key]; ok {
		return rec, nil
	}
	return DailyUsageRecord{OwnerID: ownerID, UTCDate: utcDate}, nil
}
