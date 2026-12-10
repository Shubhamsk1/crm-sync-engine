// Package idempotency builds the keys the database unique constraint checks.
// CRM APIs do not accept an idempotency key. Outbound dedupe is the dirty row
// plus the correlation id, which is not this package.
package idempotency

import (
	"fmt"

	"github.com/google/uuid"
)

const (
	ScopeInboundWebhook  = "inbound_webhook"
	ScopePipedriveCreate = "pipedrive_create"
)

// InboundWebhook dedupes a provider delivery before a fetch hint is written.
func InboundWebhook(provider, externalAccount, eventID string) string {
	return fmt.Sprintf("wh:%s:%s:%s", provider, externalAccount, eventID)
}

// PipedriveCreate is the create-intent key. A second POST is blocked while it exists.
func PipedriveCreate(connectionID, recordID uuid.UUID) string {
	return fmt.Sprintf("pd:%s:%s", connectionID, recordID)
}
