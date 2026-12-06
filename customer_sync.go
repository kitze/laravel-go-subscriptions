package subscriptions

import (
	"context"
	"strings"
)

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
//  1. Blocking sign-up when the billing provider is unreachable.
//  2. Overwriting an existing external_id belonging to another app sharing the same org.
func SyncSharedOrgCustomer(ctx context.Context, gateway CustomerSyncGateway, enabled bool, user CustomerSyncUser) CustomerSyncOutcome {
	if !enabled {
		return CustomerSyncOutcome{Status: CustomerSyncSkippedDisabled}
	}
	userID := strings.TrimSpace(user.ID)
	email := strings.TrimSpace(user.Email)
	if userID == "" || email == "" || gateway == nil {
		return CustomerSyncOutcome{Status: CustomerSyncSkippedInvalidInput}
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
		return CustomerSyncOutcome{Status: CustomerSyncCreated, CustomerID: created.ID}
	}

	ext := strings.TrimSpace(existing.ExternalID)
	if ext != "" {
		if ext == userID {
			return CustomerSyncOutcome{Status: CustomerSyncAlreadyLinked, CustomerID: existing.ID}
		}
		return CustomerSyncOutcome{
			Status:             CustomerSyncSkippedForeignExternalID,
			CustomerID:         existing.ID,
			ExistingExternalID: ext,
		}
	}

	if err := gateway.LinkExternalID(ctx, existing.ID, userID); err != nil {
		return CustomerSyncOutcome{Status: CustomerSyncFailedIgnored, ErrorMessage: err.Error()}
	}
	return CustomerSyncOutcome{Status: CustomerSyncLinkedExisting, CustomerID: existing.ID}
}
