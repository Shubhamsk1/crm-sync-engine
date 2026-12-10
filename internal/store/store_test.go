package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/Shubhamsk1/crm-sync-engine/db"
	"github.com/Shubhamsk1/crm-sync-engine/internal/idempotency"
)

func TestRepository(t *testing.T) {
	ctx := context.Background()
	ctr, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("crm"),
		postgres.WithUsername("crm"),
		postgres.WithPassword("crm"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = ctr.Terminate(context.Background())
	})
	url, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Up(ctx, url); err != nil {
		t.Fatal(err)
	}

	repo, err := New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(repo.Close)

	tenant, err := repo.CreateTenant(ctx, "acme", "Acme")
	if err != nil {
		t.Fatal(err)
	}
	got, err := repo.GetTenantBySlug(ctx, "acme")
	if err != nil || got.ID != tenant.ID {
		t.Fatalf("get tenant: %+v %v", got, err)
	}

	other, err := repo.CreateTenant(ctx, "other", "Other")
	if err != nil {
		t.Fatal(err)
	}
	connA, err := repo.CreateConnection(ctx, NewConnection{
		TenantID: tenant.ID, Provider: "hubspot", ExternalAccount: "portal-a", Status: "connected", MaxInFlight: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	connB, err := repo.CreateConnection(ctx, NewConnection{
		TenantID: other.ID, Provider: "salesforce", ExternalAccount: "org-b", Status: "connected",
	})
	if err != nil {
		t.Fatal(err)
	}
	recA := uuid.New()
	recB := uuid.New()
	if _, err := repo.pool.Exec(ctx, `INSERT INTO records (id, tenant_id, object_type, canonical) VALUES ($1,$2,'contact','{}'), ($3,$4,'contact','{}')`,
		recA, tenant.ID, recB, other.ID); err != nil {
		t.Fatal(err)
	}

	push, err := repo.UpsertPush(ctx, PushInput{
		TenantID: tenant.ID, ConnectionID: connA.ID, RecordID: recA, ObjectType: "contact", Priority: 0, StateVersion: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	again, err := repo.UpsertPush(ctx, PushInput{
		TenantID: tenant.ID, ConnectionID: connA.ID, RecordID: recA, ObjectType: "contact", Priority: 1, StateVersion: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if again.ID != push.ID || again.StateVersion != 2 || again.Priority != 1 {
		t.Fatalf("dirty row was not coalesced: %+v", again)
	}
	if _, err := repo.UpsertPush(ctx, PushInput{
		TenantID: other.ID, ConnectionID: connB.ID, RecordID: recB, ObjectType: "contact", Priority: 1, StateVersion: 1,
	}); err != nil {
		t.Fatal(err)
	}

	claimed, err := repo.Claim(ctx, "worker-1", uuid.Nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 2 {
		t.Fatalf("fair claim want 2, got %d", len(claimed))
	}
	// max_inflight on A is 1 and that row is now inflight, so a second claim takes nothing new for A.
	more, err := repo.Claim(ctx, "worker-1", uuid.Nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(more) != 0 {
		t.Fatalf("in-flight cap leaked: %+v", more)
	}

	deleted, err := repo.Complete(ctx, again.ID, 2)
	if err != nil || !deleted {
		t.Fatalf("complete: %v %v", deleted, err)
	}
	if _, err := repo.GetOutbox(ctx, again.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("row still present: %v", err)
	}

	hint, err := repo.UpsertFetchHint(ctx, FetchHintInput{
		TenantID: tenant.ID, ConnectionID: connA.ID, ExternalID: "99", ObjectType: "contact",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Connection A is still at max inflight until we complete... we completed the push, so inflight is 0.
	// Hint is pending. Claim it and reschedule.
	claimed, err = repo.Claim(ctx, "worker-2", tenant.ID)
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, row := range claimed {
		if row.ID == hint.ID {
			found = true
		}
	}
	if !found {
		t.Fatalf("hint not claimed: %+v", claimed)
	}
	if err := repo.Reschedule(ctx, hint.ID, time.Now().Add(time.Hour), 0, "rate limit"); err != nil {
		t.Fatal(err)
	}

	key := idempotency.InboundWebhook("hubspot", "portal-a", "evt-1")
	row, inserted, err := repo.InsertIdempotency(ctx, tenant.ID, idempotency.ScopeInboundWebhook, key, "", time.Time{})
	if err != nil || !inserted || row.IdempotencyKey != key {
		t.Fatalf("insert key: %+v %v %v", row, inserted, err)
	}
	_, inserted, err = repo.InsertIdempotency(ctx, tenant.ID, idempotency.ScopeInboundWebhook, key, "", time.Time{})
	if err != nil || inserted {
		t.Fatalf("duplicate key inserted=%v err=%v", inserted, err)
	}

	if err := assertRLS(ctx, repo, tenant.ID, other.ID); err != nil {
		t.Fatal(err)
	}
	if err := assertOutboxUpdateGrant(ctx, repo); err != nil {
		t.Fatal(err)
	}
}

func assertOutboxUpdateGrant(ctx context.Context, repo *Repository) error {
	conn, err := repo.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	for _, role := range []string{"crm_mcp", "crm_api", "crm_webhook"} {
		var ok bool
		if err := conn.QueryRow(ctx, `
			SELECT has_table_privilege($1, 'outbox', 'UPDATE')`, role).Scan(&ok); err != nil {
			return err
		}
		if !ok {
			return errors.New(role + " cannot update outbox")
		}
	}
	return nil
}

func assertRLS(ctx context.Context, repo *Repository, own, other uuid.UUID) error {
	conn, err := repo.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `GRANT crm_mcp TO CURRENT_USER`); err != nil {
		return err
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL ROLE crm_mcp`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('app.tenant_id', '', true)`); err != nil {
		return err
	}
	var n int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM records`).Scan(&n); err != nil {
		return err
	}
	if n != 0 {
		return errors.New("mcp with empty tenant saw rows")
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('app.tenant_id', $1, true)`, own.String()); err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM records`).Scan(&n); err != nil {
		return err
	}
	if n != 1 {
		return errors.New("mcp did not see its own record")
	}
	var otherN int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM records WHERE tenant_id = $1`, other).Scan(&otherN); err != nil {
		return err
	}
	if otherN != 0 {
		return errors.New("mcp saw another tenant")
	}
	return nil
}
