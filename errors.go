package subscriptions

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// Sentinel errors returned by subscriptions operations, implementing StatusCode() int for Laravel.
var (
	ErrAlreadySubscribed           = &Error{Status: http.StatusConflict, Code: "already_subscribed", Message: "you already have an active subscription; change or cancel it in billing"}
	ErrCheckoutPlanConflict        = &Error{Status: http.StatusConflict, Code: "checkout_plan_conflict", Message: "another plan has an open checkout; finish it or wait for it to expire before selecting a different plan"}
	ErrCheckoutPendingVerification = &Error{Status: http.StatusConflict, Code: "checkout_pending_verification", Message: "payment status is being verified; refresh billing before trying again"}
	ErrCheckoutRejected            = &Error{Status: http.StatusUnprocessableEntity, Code: "checkout_rejected", Message: "checkout was rejected"}
	ErrCheckoutUncertain           = &Error{Status: http.StatusBadGateway, Code: "checkout_uncertain", Message: "payment status is uncertain; refresh billing to recover your checkout"}
	ErrPlanNotConfigured           = &Error{Status: http.StatusUnprocessableEntity, Code: "plan_not_configured", Message: "plan is not configured"}
	ErrRateLimitExceeded           = &Error{Status: http.StatusTooManyRequests, Code: "rate_limit_exceeded", Message: "account request limit exceeded"}
	ErrEntitlementRequired         = &Error{Status: http.StatusPaymentRequired, Code: "entitlement_required", Message: "an active subscription plan is required for this resource"}
	ErrProviderError               = &Error{Status: http.StatusBadGateway, Code: "provider_error", Message: "subscription provider request failed"}
	ErrSyncConflict                = &Error{Status: http.StatusConflict, Code: "sync_conflict", Message: "subscription sync conflicted with concurrent updates; retry later"}
	ErrInvalidInput                = &Error{Status: http.StatusUnprocessableEntity, Code: "invalid_input", Message: "invalid subscriptions input"}
	ErrInvalidConfig               = &Error{Status: http.StatusInternalServerError, Code: "invalid_config", Message: "invalid subscriptions configuration"}
	ErrStorage                     = &Error{Status: http.StatusInternalServerError, Code: "storage_error", Message: "internal subscription storage error"}
)

// Error is a domain error with an HTTP status code and optional rate-limit metadata.
type Error struct {
	Status         int
	Code           string
	Message        string
	Window         string
	Limit          int64
	ResetAt        int64
	RetryAfterSecs int64
	Err            error
}

func (e *Error) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return http.StatusText(e.Status)
}

func (e *Error) StatusCode() int {
	if e.Status > 0 {
		return e.Status
	}
	return http.StatusInternalServerError
}

func (e *Error) Unwrap() error {
	return e.Err
}

// Header attaches Retry-After and X-RateLimit-* headers for rate-limit errors.
func (e *Error) Header() http.Header {
	if e.Code != ErrRateLimitExceeded.Code {
		return nil
	}
	h := make(http.Header)
	if e.Limit > 0 {
		h.Set("X-RateLimit-Limit", strconv.FormatInt(e.Limit, 10))
		h.Set("X-RateLimit-Remaining", "0")
	}
	if e.ResetAt > 0 {
		h.Set("X-RateLimit-Reset", strconv.FormatInt(e.ResetAt, 10))
		retry := e.RetryAfterSecs
		if retry <= 0 {
			retry = e.ResetAt - time.Now().Unix()
		}
		if retry < 1 {
			retry = 1
		}
		h.Set("Retry-After", strconv.FormatInt(retry, 10))
	}
	return h
}

func (e *Error) Is(target error) bool {
	var other *Error
	if errors.As(target, &other) {
		return e.Code != "" && e.Code == other.Code
	}
	return false
}

func wrapError(base *Error, detail string, cause error) *Error {
	msg := base.Message
	if detail != "" {
		msg = fmt.Sprintf("%s: %s", base.Message, detail)
	}
	return &Error{
		Status:  base.Status,
		Code:    base.Code,
		Message: msg,
		Err:     cause,
	}
}

func rateLimitError(window string, limit, resetAt, nowSecs int64) *Error {
	retry := resetAt - nowSecs
	if retry < 1 {
		retry = 1
	}
	return &Error{
		Status:         http.StatusTooManyRequests,
		Code:           ErrRateLimitExceeded.Code,
		Message:        fmt.Sprintf("account limit reached: %d requests per %s; resets at unix timestamp %d", limit, window, resetAt),
		Window:         window,
		Limit:          limit,
		ResetAt:        resetAt,
		RetryAfterSecs: retry,
	}
}
