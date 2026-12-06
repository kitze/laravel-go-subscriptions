package subscriptions

import (
	"fmt"
	"strings"
	"time"
)

const (
	WindowKindMinute        = "minute"
	WindowKindDay           = "day"
	WindowKindBillingMinute = "billing-minute"

	MinuteWindowSecs int64 = 60
	DayWindowSecs    int64 = 86_400
)

// BucketKind selects which account-wide quota bucket applies to an incoming request.
type BucketKind int

const (
	BucketData BucketKind = iota
	BucketBilling
	BucketCustom
)

// RequestBucket identifies the account-wide rate-limit bucket enforced on a request.
type RequestBucket struct {
	Kind         BucketKind
	WindowKind   string
	DurationSecs int64
	MaxRequests  int64
}

// DataBucket returns the standard plan-based minute + day quota bucket.
func DataBucket() RequestBucket { return RequestBucket{Kind: BucketData} }

// BillingBucket returns the dedicated billing/usage minute quota bucket.
func BillingBucket() RequestBucket { return RequestBucket{Kind: BucketBilling} }

// CustomBucket returns a custom fixed-window quota bucket.
func CustomBucket(windowKind string, durationSecs, maxRequests int64) RequestBucket {
	return RequestBucket{
		Kind:         BucketCustom,
		WindowKind:   windowKind,
		DurationSecs: durationSecs,
		MaxRequests:  maxRequests,
	}
}

// ClassifyPath classifies a route path so billing & usage routes stay reachable under BucketBilling
// even when the account's data quota is exhausted.
func ClassifyPath(path string) RequestBucket {
	trimmed := strings.TrimSpace(path)
	if strings.HasPrefix(trimmed, "billing.") ||
		trimmed == "/billing" ||
		strings.HasPrefix(trimmed, "/billing/") ||
		trimmed == "/api/billing" ||
		strings.HasPrefix(trimmed, "/api/billing/") ||
		trimmed == "usage" ||
		strings.HasSuffix(trimmed, ".usage") ||
		trimmed == "/usage" ||
		trimmed == "/api/usage" {
		return BillingBucket()
	}
	return DataBucket()
}

// WindowLimitOutcome is the consumption result for one fixed window.
type WindowLimitOutcome struct {
	WindowKind  string `json:"windowKind"`
	Count       int64  `json:"count"`
	Limit       int64  `json:"limit"`
	Remaining   int64  `json:"remaining"`
	WindowStart int64  `json:"windowStart"`
	ResetAt     int64  `json:"resetAt"`
}

// AccountLimitOutcome is returned when enforcing one or more account-wide quota windows.
type AccountLimitOutcome struct {
	Plan    string               `json:"plan"`
	Windows []WindowLimitOutcome `json:"windows"`
}

// DailyUsageRecord holds daily UTC request and unit totals for one owner.
type DailyUsageRecord struct {
	OwnerID  string `json:"ownerId"`
	UTCDate  string `json:"utcDate"`
	Requests int64  `json:"requests"`
	Units    int64  `json:"units"`
}

// AlignWindow computes the Euclidean-aligned fixed window (windowStart, resetAt) in unix seconds.
func AlignWindow(nowSecs, durationSecs int64) (windowStart, resetAt int64) {
	dur := max(durationSecs, int64(1))
	q := nowSecs / dur
	r := nowSecs % dur
	if r < 0 {
		q--
	}
	start := q * dur
	return start, saturatingAdd(start, dur)
}

// UnixSecsToUTCDate formats unix seconds as a UTC YYYY-MM-DD date string.
func UnixSecsToUTCDate(secs int64) string {
	return time.Unix(secs, 0).UTC().Format("2006-01-02")
}

func validateOwnerID(ownerID string) (string, error) {
	if len(ownerID) == 0 || len(ownerID) > 128 {
		return "", wrapError(ErrInvalidInput, "owner_id must be 1..=128 bytes", nil)
	}
	if strings.TrimSpace(ownerID) != ownerID {
		return "", wrapError(ErrInvalidInput, "owner_id must not have leading/trailing whitespace", nil)
	}
	for _, r := range ownerID {
		if r < 0x20 || r == 0x7f {
			return "", wrapError(ErrInvalidInput, "owner_id must not contain control characters", nil)
		}
	}
	return ownerID, nil
}

func validateWindowKind(kind string) (string, error) {
	if len(kind) == 0 || len(kind) > 64 {
		return "", wrapError(ErrInvalidInput, "window_kind must be 1..=64 ASCII slug characters", nil)
	}
	for i := 0; i < len(kind); i++ {
		b := kind[i]
		if !((b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '-' || b == '_' || b == '.') {
			return "", wrapError(ErrInvalidInput, "window_kind must be 1..=64 ASCII slug characters", nil)
		}
	}
	return kind, nil
}

func validateUTCDate(utcDate string) (string, error) {
	if len(utcDate) != 10 || utcDate[4] != '-' || utcDate[7] != '-' {
		return "", wrapError(ErrInvalidInput, "utc_date must have format YYYY-MM-DD", nil)
	}
	for i := 0; i < 10; i++ {
		if i == 4 || i == 7 {
			continue
		}
		if utcDate[i] < '0' || utcDate[i] > '9' {
			return "", wrapError(ErrInvalidInput, "utc_date must have format YYYY-MM-DD", nil)
		}
	}
	if _, err := time.Parse("2006-01-02", utcDate); err != nil {
		return "", wrapError(ErrInvalidInput, fmt.Sprintf("invalid utc_date %q", utcDate), err)
	}
	return utcDate, nil
}
