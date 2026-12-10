// Package connector is the CRM adapter contract. Live HubSpot, Salesforce,
// and Pipedrive adapters are later units. They must implement Connector and
// send every HTTP call through an http.RoundTripper that acquires a rate-limit
// token.
package connector

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/google/uuid"
)

type Provider string

const (
	ProviderHubSpot    Provider = "hubspot"
	ProviderSalesforce Provider = "salesforce"
	ProviderPipedrive  Provider = "pipedrive"
)

type ObjectType string

const (
	ObjectContact  ObjectType = "contact"
	ObjectDeal     ObjectType = "deal"
	ObjectActivity ObjectType = "activity" // specified, not in the first milestone
)

type IdempotencyStyle string

const (
	IdempotencyExternalID IdempotencyStyle = "external_id"
	IdempotencyIntent     IdempotencyStyle = "create_intent"
)

// Capabilities is the published ceiling a connection starts from.
// SearchRatePerSec is zero when the CRM has no separate search bucket.
type Capabilities struct {
	Provider         Provider
	Objects          []ObjectType
	MaxBatchSize     int
	MaxRatePerSec    float64
	BurstCapacity    float64
	MaxInFlight      int
	Window           time.Duration
	SearchRatePerSec float64
	Idempotency      IdempotencyStyle
}

// HTTPCalls is how many request-tokens a batch of n records spends before an
// endpoint-specific weight replaces it.
func (c Capabilities) HTTPCalls(records int) int {
	if records <= 0 {
		return 0
	}
	if c.MaxBatchSize <= 1 {
		return records
	}
	return (records + c.MaxBatchSize - 1) / c.MaxBatchSize
}

// DefaultCapabilities returns the MVP ceilings from the low-level design.
func DefaultCapabilities(p Provider) Capabilities {
	objects := []ObjectType{ObjectContact, ObjectDeal}
	switch p {
	case ProviderHubSpot:
		return Capabilities{
			Provider: p, Objects: objects,
			MaxBatchSize: 100, MaxRatePerSec: 11, BurstCapacity: 11,
			MaxInFlight: 8, Window: 10 * time.Second, SearchRatePerSec: 5,
			Idempotency: IdempotencyExternalID,
		}
	case ProviderSalesforce:
		return Capabilities{
			Provider: p, Objects: objects,
			MaxBatchSize: 200, MaxRatePerSec: 10, BurstCapacity: 10,
			MaxInFlight: 10, Window: time.Second, SearchRatePerSec: 0,
			Idempotency: IdempotencyExternalID,
		}
	case ProviderPipedrive:
		return Capabilities{
			Provider: p, Objects: objects,
			MaxBatchSize: 1, MaxRatePerSec: 40, BurstCapacity: 40,
			MaxInFlight: 4, Window: 2 * time.Second, SearchRatePerSec: 5,
			Idempotency: IdempotencyIntent,
		}
	default:
		return Capabilities{Provider: p, Objects: objects}
	}
}

type Connection struct {
	ID              uuid.UUID
	TenantID        uuid.UUID
	Provider        Provider
	ExternalAccount string
}

type FetchRequest struct {
	Connection   Connection
	Object       ObjectType
	Cursor       string
	UpdatedSince time.Time
	Limit        int
	Fields       []string
}

type ExternalRecord struct {
	ExternalID      string
	CorrelationID   string
	SourceUpdatedAt time.Time
	Deleted         bool
	Fields          map[string]any
	Raw             json.RawMessage
}

type FetchPage struct {
	Records    []ExternalRecord
	NextCursor string
	Done       bool
}

type UpsertRecord struct {
	RecordID   uuid.UUID
	ExternalID string
	Fields     map[string]any
}

type BatchUpsertRequest struct {
	Connection Connection
	Object     ObjectType
	Records    []UpsertRecord
}

type ItemResult struct {
	RecordID   uuid.UUID
	ExternalID string
	Err        error
}

type BatchUpsertResult struct {
	Items      []ItemResult
	WholeBatch bool
}

type SubscribeRequest struct {
	Connection  Connection
	Object      ObjectType
	CallbackURL string
	Secret      string
}

type Subscription struct {
	ProviderSubscriptionID string
}

type WebhookRequest struct {
	Headers    http.Header
	Body       []byte
	ReceivedAt time.Time
	RequestURI string
}

type InboundEvent struct {
	ProviderEventID string
	ExternalAccount string
	Object          ObjectType
	ExternalID      string
	OccurredAt      time.Time
}

type Credential struct {
	AccessToken  string
	RefreshToken string
	ExpiresAt    time.Time
	Scopes       []string
}

// Connector is implemented by each CRM and by the in-memory fake.
// Live adapters accept an http.RoundTripper so every outbound call acquires a token.
type Connector interface {
	Provider() Provider
	Capabilities(ctx context.Context, conn Connection) (Capabilities, error)
	Fetch(ctx context.Context, req FetchRequest) (FetchPage, error)
	BatchUpsert(ctx context.Context, req BatchUpsertRequest) (BatchUpsertResult, error)
	Subscribe(ctx context.Context, req SubscribeRequest) (Subscription, error)
	VerifyWebhook(ctx context.Context, req WebhookRequest) ([]InboundEvent, error)
	Refresh(ctx context.Context, conn Connection, cred Credential) (Credential, error)
}
