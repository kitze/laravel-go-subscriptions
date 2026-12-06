package subscriptions

import (
	"context"
	"net/http"
	"slices"
	"strconv"

	"go.laravel.com/web"
)

type entitlementCtxKey struct{}

// WithEntitlement attaches an evaluated EntitlementState to ctx.
func WithEntitlement(ctx context.Context, state EntitlementState) context.Context {
	return context.WithValue(ctx, entitlementCtxKey{}, state)
}

// EntitlementFromContext extracts the EntitlementState stored by RequirePlan middleware.
func EntitlementFromContext(ctx context.Context) (EntitlementState, bool) {
	state, ok := ctx.Value(entitlementCtxKey{}).(EntitlementState)
	return state, ok
}

// RequirePlan is a Laravel web.Middleware entitlement guard enforcing subscription tier access.
//
// Configure either MinPlan (rank-based: any paid tier with Rank >= MinPlan's Rank passes),
// AllowedPlans (explicit slug allowlist), or leave both empty to allow any active paid/lifetime/grace tier.
type RequirePlan struct {
	// Service optionally overrides subscriptions.From(r).
	Service *Service
	// OwnerResolver extracts the account/user ID from the request (required unless a default header/user resolver is used).
	OwnerResolver func(r *web.Request) (string, bool)
	// MinPlan requires an active tier with Rank >= MinPlan's Rank (e.g. "pro", "lifetime").
	MinPlan string
	// AllowedPlans restricts access to an explicit set of active plan slugs.
	AllowedPlans []string
	// DenyGrace rejects grace-period access (by default grace-period access is allowed).
	DenyGrace bool
	// RejectRedirect redirects non-JSON browser requests to this path (e.g. "/pricing") instead of 402.
	RejectRedirect string
	// RejectStatus overrides the HTTP status when rejecting JSON/API requests (default 402 Payment Required).
	RejectStatus int
}

// Handle implements web.Middleware.
func (m RequirePlan) Handle(r *web.Request, next web.Next) *web.Response {
	svc := m.Service
	if svc == nil {
		svc = From(r)
	}
	if svc == nil {
		return web.Fail(ErrInvalidConfig)
	}
	if m.OwnerResolver == nil {
		return web.Abort(http.StatusUnauthorized)
	}
	ownerID, ok := m.OwnerResolver(r)
	if !ok || ownerID == "" {
		return web.Abort(http.StatusUnauthorized)
	}

	state, _, err := svc.ActiveEntitlement(r, ownerID)
	if err != nil {
		return web.Fail(err)
	}

	if !m.isEntitled(svc.Catalog(), state) {
		if m.RejectRedirect != "" && !r.ExpectsJSON() {
			return web.Redirect(m.RejectRedirect)
		}
		status := m.RejectStatus
		if status == 0 {
			status = http.StatusPaymentRequired
		}
		return web.Fail(&Error{
			Status:  status,
			Code:    ErrEntitlementRequired.Code,
			Message: ErrEntitlementRequired.Message,
		})
	}

	ctx := WithEntitlement(r.Context(), state)
	return next(r.WithContext(ctx))
}

func (m RequirePlan) isEntitled(catalog *PlanCatalog, state EntitlementState) bool {
	if !state.IsPaidOrGrace() {
		return false
	}
	if m.DenyGrace && state.IsInGrace() {
		return false
	}
	if len(m.AllowedPlans) > 0 {
		return slices.Contains(m.AllowedPlans, state.Plan)
	}
	if m.MinPlan != "" {
		minTier, okMin := catalog.Tier(m.MinPlan)
		curTier, okCur := catalog.Tier(state.Plan)
		if !okMin || !okCur {
			return false
		}
		return curTier.Rank >= minTier.Rank
	}
	return true
}

// EnforceQuota is a Laravel web.Middleware enforcing account-wide minute/day or billing quotas
// and attaching X-RateLimit-* response headers.
type EnforceQuota struct {
	// Service optionally overrides subscriptions.From(r).
	Service *Service
	// OwnerResolver extracts the account/user ID from the request.
	OwnerResolver func(r *web.Request) (string, bool)
	// Bucket optionally forces a specific RequestBucket; when nil, ClassifyPath(r.URL.Path) is used.
	Bucket *RequestBucket
}

// Handle implements web.Middleware.
func (m EnforceQuota) Handle(r *web.Request, next web.Next) *web.Response {
	svc := m.Service
	if svc == nil {
		svc = From(r)
	}
	if svc == nil {
		return web.Fail(ErrInvalidConfig)
	}
	if m.OwnerResolver == nil {
		return web.Abort(http.StatusUnauthorized)
	}
	ownerID, ok := m.OwnerResolver(r)
	if !ok || ownerID == "" {
		return web.Abort(http.StatusUnauthorized)
	}

	bucket := ClassifyPath(r.URL.Path)
	if m.Bucket != nil {
		bucket = *m.Bucket
	}

	outcome, err := svc.ConsumeRequestLimit(r, ownerID, bucket)
	if err != nil {
		return web.Fail(err)
	}

	res := next(r)
	if res != nil && len(outcome.Windows) > 0 {
		if res.Header == nil {
			res.Header = make(http.Header)
		}
		// Expose the tightest remaining window on standard rate-limit headers.
		tightest := outcome.Windows[0]
		for _, w := range outcome.Windows[1:] {
			if w.Remaining < tightest.Remaining {
				tightest = w
			}
		}
		res.Header.Set("X-RateLimit-Plan", outcome.Plan)
		res.Header.Set("X-RateLimit-Limit", strconv.FormatInt(tightest.Limit, 10))
		res.Header.Set("X-RateLimit-Remaining", strconv.FormatInt(tightest.Remaining, 10))
		res.Header.Set("X-RateLimit-Reset", strconv.FormatInt(tightest.ResetAt, 10))
	}
	return res
}
