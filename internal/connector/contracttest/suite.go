// Package contracttest is the reusable Connector suite. The fake runs it.
// A later real adapter runs the same suite against a sandbox by passing New.
// Fault subtests run only when ApplyFault is set.
package contracttest

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shubhamsk1/crm-sync-engine/internal/connector"
)

// Fault is the deterministic injection the suite asks the harness to apply.
type Fault struct {
	Latency    time.Duration
	FailCall   int
	Kind       connector.Kind
	RetryAfter time.Duration
	CrashAfter int
}

// Harness builds a fresh connector per subtest.
type Harness struct {
	New        func() connector.Connector
	ApplyFault func(connector.Connector, Fault)
}

func Run(t *testing.T, h Harness) {
	t.Helper()
	if h.New == nil {
		t.Fatal("harness New is required")
	}
	ctx := context.Background()

	t.Run("capabilities", func(t *testing.T) {
		c := h.New()
		caps, err := c.Capabilities(ctx, conn())
		if err != nil {
			t.Fatal(err)
		}
		if caps.Provider != c.Provider() || caps.MaxBatchSize < 1 || caps.MaxRatePerSec <= 0 {
			t.Fatalf("capabilities: %+v", caps)
		}
	})

	t.Run("upsert is idempotent on record id", func(t *testing.T) {
		c := h.New()
		cn := conn()
		id := uuid.New()
		first, err := c.BatchUpsert(ctx, batch(cn, id, "", map[string]any{"email": "a@example.test"}))
		if err != nil {
			t.Fatal(err)
		}
		if len(first.Items) != 1 || first.Items[0].ExternalID == "" {
			t.Fatalf("first upsert: %+v", first)
		}
		second, err := c.BatchUpsert(ctx, batch(cn, id, first.Items[0].ExternalID, map[string]any{"email": "b@example.test"}))
		if err != nil {
			t.Fatal(err)
		}
		if second.Items[0].ExternalID != first.Items[0].ExternalID {
			t.Fatalf("external id changed: %s %s", first.Items[0].ExternalID, second.Items[0].ExternalID)
		}
		page, err := c.Fetch(ctx, connector.FetchRequest{Connection: cn, Object: connector.ObjectContact, Limit: 10})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Records) != 1 {
			t.Fatalf("want 1 record, got %d", len(page.Records))
		}
		if page.Records[0].Fields["email"] != "b@example.test" {
			t.Fatalf("fields: %+v", page.Records[0].Fields)
		}
		if page.Records[0].CorrelationID != id.String() {
			t.Fatalf("correlation id: %s", page.Records[0].CorrelationID)
		}
	})

	t.Run("fetch pages", func(t *testing.T) {
		c := h.New()
		cn := conn()
		for i := 0; i < 5; i++ {
			if _, err := c.BatchUpsert(ctx, batch(cn, uuid.New(), "", map[string]any{"n": i})); err != nil {
				t.Fatal(err)
			}
		}
		seen := 0
		cursor := ""
		for {
			page, err := c.Fetch(ctx, connector.FetchRequest{Connection: cn, Object: connector.ObjectContact, Limit: 2, Cursor: cursor})
			if err != nil {
				t.Fatal(err)
			}
			seen += len(page.Records)
			if page.Done {
				break
			}
			if page.NextCursor == "" || page.NextCursor == cursor {
				t.Fatal("cursor did not advance")
			}
			cursor = page.NextCursor
		}
		if seen != 5 {
			t.Fatalf("paged %d", seen)
		}
	})

	t.Run("subscribe and verify", func(t *testing.T) {
		c := h.New()
		cn := conn()
		sub, err := c.Subscribe(ctx, connector.SubscribeRequest{
			Connection: cn, Object: connector.ObjectContact, CallbackURL: "https://example.test/hook", Secret: "s3cret",
		})
		if err != nil || sub.ProviderSubscriptionID == "" {
			t.Fatalf("subscribe: %+v %v", sub, err)
		}
		body, _ := json.Marshal([]connector.InboundEvent{{
			ProviderEventID: "evt-1",
			ExternalAccount: cn.ExternalAccount,
			Object:          connector.ObjectContact,
			ExternalID:      "99",
		}})
		hdr := make(http.Header)
		hdr.Set("X-Fake-Secret", "s3cret")
		events, err := c.VerifyWebhook(ctx, connector.WebhookRequest{Headers: hdr, Body: body, ReceivedAt: time.Now()})
		if err != nil || len(events) != 1 || events[0].ProviderEventID != "evt-1" {
			t.Fatalf("verify: %+v %v", events, err)
		}
		hdr.Set("X-Fake-Secret", "nope")
		if _, err := c.VerifyWebhook(ctx, connector.WebhookRequest{Headers: hdr, Body: body, ReceivedAt: time.Now()}); err == nil {
			t.Fatal("expected bad signature")
		} else if ce, ok := connector.AsError(err); !ok || ce.Status != 401 || ce.Retryable() {
			t.Fatalf("bad signature error: %v", err)
		}
	})

	t.Run("refresh", func(t *testing.T) {
		c := h.New()
		out, err := c.Refresh(ctx, conn(), connector.Credential{AccessToken: "old", ExpiresAt: time.Now()})
		if err != nil || out.AccessToken == "old" {
			t.Fatalf("refresh: %+v %v", out, err)
		}
	})

	if h.ApplyFault == nil {
		return
	}

	t.Run("rate limit", func(t *testing.T) {
		c := h.New()
		h.ApplyFault(c, Fault{FailCall: 1, Kind: connector.KindRateLimited, RetryAfter: 2 * time.Second})
		_, err := c.BatchUpsert(ctx, batch(conn(), uuid.New(), "", map[string]any{"email": "a@example.test"}))
		ce, ok := connector.AsError(err)
		if !ok || ce.Kind != connector.KindRateLimited || ce.RetryAfter != 2*time.Second || !ce.Retryable() || ce.CountsTowardDLQ() {
			t.Fatalf("rate limit: %v", err)
		}
	})

	t.Run("unavailable", func(t *testing.T) {
		c := h.New()
		h.ApplyFault(c, Fault{FailCall: 1, Kind: connector.KindUnavailable})
		_, err := c.BatchUpsert(ctx, batch(conn(), uuid.New(), "", map[string]any{"email": "a@example.test"}))
		ce, ok := connector.AsError(err)
		if !ok || ce.Kind != connector.KindUnavailable || !ce.CountsTowardDLQ() {
			t.Fatalf("unavailable: %v", err)
		}
	})

	t.Run("latency", func(t *testing.T) {
		c := h.New()
		h.ApplyFault(c, Fault{Latency: 40 * time.Millisecond})
		start := time.Now()
		if _, err := c.BatchUpsert(ctx, batch(conn(), uuid.New(), "", map[string]any{"email": "a@example.test"})); err != nil {
			t.Fatal(err)
		}
		if time.Since(start) < 40*time.Millisecond {
			t.Fatal("latency was not applied")
		}
	})

	t.Run("crash after apply", func(t *testing.T) {
		c := h.New()
		h.ApplyFault(c, Fault{CrashAfter: 1})
		cn := conn()
		id := uuid.New()
		res, err := c.BatchUpsert(ctx, batch(cn, id, "", map[string]any{"email": "a@example.test"}))
		if err == nil {
			t.Fatal("expected crash after apply")
		}
		if len(res.Items) != 1 {
			t.Fatalf("crash should keep the write: %+v", res)
		}
		if _, err := c.Fetch(ctx, connector.FetchRequest{Connection: cn, Object: connector.ObjectContact}); err == nil {
			t.Fatal("expected dead crm")
		}
	})
}

func conn() connector.Connection {
	return connector.Connection{
		ID:              uuid.MustParse("33333333-3333-4333-8333-333333333333"),
		TenantID:        uuid.MustParse("11111111-1111-4111-8111-111111111111"),
		Provider:        connector.ProviderHubSpot,
		ExternalAccount: "portal-1",
	}
}

func batch(cn connector.Connection, id uuid.UUID, external string, fields map[string]any) connector.BatchUpsertRequest {
	return connector.BatchUpsertRequest{
		Connection: cn,
		Object:     connector.ObjectContact,
		Records: []connector.UpsertRecord{{
			RecordID: id, ExternalID: external, Fields: fields,
		}},
	}
}
