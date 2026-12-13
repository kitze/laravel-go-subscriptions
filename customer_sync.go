package subscriptions

import (
	"context"
	"strings"
	"time"
)

// DefaultCustomerSyncTimeout bounds shared-org customer sync so billing outages never stall registration indefinitely.
const DefaultCustomerSyncTimeout = 5 * time.Second

// CustomerSyncUser is the minimal identity needed for shared-organization billing customer sync.
type CustomerSyncUser struct {
	ID    string `json:"id"`
	Email string `json:"email"`
	Name  string `json:"name,omitempty"`
}

// ProviderCustomer is a billing provider customer summary (e.g. Polar).
type ProviderCustomer struct {
	ID         string `json:"id"`
	Email      string `json:"email"`
	ExternalID string `json:"externalId,omitempty"`
}

// CustomerSyncStatus describes the non-fatal outcome of SyncSharedOrgCustomer.
type CustomerSyncStatus string

const (
	CustomerSyncSkippedDisabled          CustomerSyncStatus = "skipped_disabled"
	CustomerSyncSkippedInvalidInput      CustomerSyncStatus = "skipped_invalid_input"
	CustomerSyncCreated                  CustomerSyncStatus = "created"
	CustomerSyncAlreadyLinked            CustomerSyncStatus = "already_linked"
	CustomerSyncLinkedExisting           CustomerSyncStatus = "linked_existing"
	CustomerSyncSkippedForeignExternalID CustomerSyncStatus = "skipped_foreign_external_id"
	CustomerSyncFailedIgnored            CustomerSyncStatus = "failed_ignored"
)

// CustomerSyncOutcome is returned by SyncSharedOrgCustomer.
// Every variant is non-fatal so sign-up / OAuth callbacks are never blocked by billing outages.
type CustomerSyncOutcome struct {
	Status             CustomerSyncStatus
	CustomerID         string
	ExistingExternalID string
	ErrorMessage       string
}

// CustomerSyncGateway abstracts provider customer lookup/creation/linking.
type CustomerSyncGateway interface {
	FindCustomerByEmail(ctx context.Context, email string) (*ProviderCustomer, error)
	CreateCustomer(ctx context.Context, email, externalID, name string) (*ProviderCustomer, error)
	LinkExternalID(ctx context.Context, customerID, externalID string) error
}

// SyncSharedOrgCustomer links a newly signed-up user to a shared-org billing customer without ever:
//  1. Blocking sign-up when the billing provider is unreachable (bounded by DefaultCustomerSyncTimeout).
//  2. Overwriting an existing external_id belonging to another app sharing the same org.
func SyncSharedOrgCustomer(ctx context.Context, gateway CustomerSyncGateway, enabled bool, user CustomerSyncUser) CustomerSyncOutcome {
	return SyncSharedOrgCustomerWithTimeout(ctx, gateway, enabled, user, DefaultCustomerSyncTimeout)
}

// SyncSharedOrgCustomerWithTimeout runs shared-org customer sync bounded by timeout when timeout > 0.
func SyncSharedOrgCustomerWithTimeout(ctx context.Context, gateway CustomerSyncGateway, enabled bool, user CustomerSyncUser, timeout time.Duration) CustomerSyncOutcome {
	if !enabled {
		return CustomerSyncOutcome{Status: CustomerSyncSkippedDisabled}
	}
	userID := strings.TrimSpace(user.ID)
	email := strings.TrimSpace(user.Email)
	if userID == "" || email == "" || gateway == nil {
		return CustomerSyncOutcome{Status: CustomerSyncSkippedInvalidInput}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	existing, err := gateway.FindCustomerByEmail(ctx, email)
	if err != nil {
		return CustomerSyncOutcome{Status: CustomerSyncFailedIgnored, ErrorMessage: err.Error()}
	}
	if existing == nil {
		created, err := gateway.CreateCustomer(ctx, email, userID, strings.TrimSpace(user.Name))
		if err != nil {
			return CustomerSyncOutcome{Status: CustomerSyncFailedIgnored, ErrorMessage: err.Error()}
		}
		if created == nil || strings.TrimSpace(created.ID) == "" {
			return CustomerSyncOutcome{Status: CustomerSyncFailedIgnored, ErrorMessage: "provider returned empty customer"}
		}
		return CustomerSyncOutcome{Status: CustomerSyncCreated, CustomerID: strings.TrimSpace(created.ID)}
	}
	existingID := strings.TrimSpace(existing.ID)
	if existingID == "" {
		return CustomerSyncOutcome{Status: CustomerSyncFailedIgnored, ErrorMessage: "provider returned customer without id"}
	}

	ext := strings.TrimSpace(existing.ExternalID)
	if ext != "" {
		if ext == userID {
			return CustomerSyncOutcome{Status: CustomerSyncAlreadyLinked, CustomerID: existingID}
		}
		return CustomerSyncOutcome{
			Status:             CustomerSyncSkippedForeignExternalID,
			CustomerID:         existingID,
			ExistingExternalID: ext,
		}
	}

	if err := gateway.LinkExternalID(ctx, existingID, userID); err != nil {
		return CustomerSyncOutcome{Status: CustomerSyncFailedIgnored, ErrorMessage: err.Error()}
	}
	return CustomerSyncOutcome{Status: CustomerSyncLinkedExisting, CustomerID: existingID}
}
