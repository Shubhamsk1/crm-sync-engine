// Package store is the pgx repository later units build on.
// The claim query is the work queue. It is hand-written next to the method
// because the lateral FOR UPDATE is the contract, not a generated one-liner.
package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrNotFound = errors.New("not found")

type Tenant struct {
	ID        uuid.UUID
	Slug      string
	Name      string
	Status    string
	CreatedAt time.Time
	UpdatedAt time.Time
}

type Connection struct {
	ID              uuid.UUID
	TenantID        uuid.UUID
	Provider        string
	ExternalAccount string
	Status          string
	MaxInFlight     int
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

type Outbox struct {
	ID           uuid.UUID
	TenantID     uuid.UUID
	ConnectionID uuid.UUID
	RecordID     *uuid.UUID
	ExternalID   *string
	ObjectType   string
	Op           string
	Priority     int16
	Status       string
	StateVersion int64
	AvailableAt  time.Time
	ClaimedAt    *time.Time
	ClaimedBy    *string
	LeaseUntil   *time.Time
	Attempt      int
	LastError    *string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type IdempotencyKey struct {
	TenantID       uuid.UUID
	Scope          string
	IdempotencyKey string
	RequestHash    *string
	CreatedAt      time.Time
	ExpiresAt      time.Time
}

type Repository struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, databaseURL string) (*Repository, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pgx ping: %w", err)
	}
	return &Repository{pool: pool}, nil
}

func (r *Repository) Close() { r.pool.Close() }

func (r *Repository) Pool() *pgxpool.Pool { return r.pool }

func (r *Repository) CreateTenant(ctx context.Context, slug, name string) (Tenant, error) {
	row := r.pool.QueryRow(ctx, `
		INSERT INTO tenants (slug, name) VALUES ($1, $2)
		RETURNING id, slug, name, status, created_at, updated_at`, slug, name)
	return scanTenant(row)
}

func (r *Repository) GetTenant(ctx context.Context, id uuid.UUID) (Tenant, error) {
	row := r.pool.QueryRow(ctx, `
		SELECT id, slug, name, status, created_at, updated_at FROM tenants WHERE id = $1`, id)
	t, err := scanTenant(row)
	return t, mapNotFound(err)
}

func (r *Repository) GetTenantBySlug(ctx context.Context, slug string) (Tenant, error) {
	row := r.pool.QueryRow(ctx, `
		SELECT id, slug, name, status, created_at, updated_at FROM tenants WHERE slug = $1`, slug)
	t, err := scanTenant(row)
	return t, mapNotFound(err)
}

type NewConnection struct {
	TenantID        uuid.UUID
	Provider        string
	ExternalAccount string
	Status          string
	MaxInFlight     int
}

func (r *Repository) CreateConnection(ctx context.Context, in NewConnection) (Connection, error) {
	if in.Status == "" {
		in.Status = "provisioning"
	}
	if in.MaxInFlight == 0 {
		in.MaxInFlight = 8
	}
	row := r.pool.QueryRow(ctx, `
		INSERT INTO crm_connections (tenant_id, provider, external_account, status, max_inflight)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING id, tenant_id, provider, external_account, status, max_inflight, created_at, updated_at`,
		in.TenantID, in.Provider, in.ExternalAccount, in.Status, in.MaxInFlight)
	return scanConnection(row)
}

func (r *Repository) GetConnection(ctx context.Context, id uuid.UUID) (Connection, error) {
	row := r.pool.QueryRow(ctx, `
		SELECT id, tenant_id, provider, external_account, status, max_inflight, created_at, updated_at
		FROM crm_connections WHERE id = $1`, id)
	c, err := scanConnection(row)
	return c, mapNotFound(err)
}

func (r *Repository) ListConnectionsByTenant(ctx context.Context, tenantID uuid.UUID) ([]Connection, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, tenant_id, provider, external_account, status, max_inflight, created_at, updated_at
		FROM crm_connections WHERE tenant_id = $1 ORDER BY provider`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Connection
	for rows.Next() {
		c, err := scanConnection(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (r *Repository) UpdateConnectionStatus(ctx context.Context, id uuid.UUID, status string) error {
	tag, err := r.pool.Exec(ctx, `UPDATE crm_connections SET status = $2 WHERE id = $1`, id, status)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

type PushInput struct {
	TenantID     uuid.UUID
	ConnectionID uuid.UUID
	RecordID     uuid.UUID
	ObjectType   string
	Priority     int16
	StateVersion int64
}

func (r *Repository) UpsertPush(ctx context.Context, in PushInput) (Outbox, error) {
	row := r.pool.QueryRow(ctx, `
		INSERT INTO outbox (
		  tenant_id, connection_id, record_id, object_type, op,
		  priority, state_version, available_at
		) VALUES ($1, $2, $3, $4, 'push', $5, $6, now())
		ON CONFLICT (connection_id, record_id, op) WHERE record_id IS NOT NULL
		DO UPDATE SET
		  state_version = EXCLUDED.state_version,
		  priority = GREATEST(outbox.priority, EXCLUDED.priority),
		  available_at = CASE WHEN outbox.status = 'inflight' THEN outbox.available_at ELSE now() END,
		  status = CASE WHEN outbox.status = 'inflight' THEN outbox.status ELSE 'pending' END
		RETURNING `+outboxCols, in.TenantID, in.ConnectionID, in.RecordID, in.ObjectType, in.Priority, in.StateVersion)
	return scanOutbox(row)
}

type FetchHintInput struct {
	TenantID     uuid.UUID
	ConnectionID uuid.UUID
	ExternalID   string
	ObjectType   string
}

func (r *Repository) UpsertFetchHint(ctx context.Context, in FetchHintInput) (Outbox, error) {
	row := r.pool.QueryRow(ctx, `
		INSERT INTO outbox (
		  tenant_id, connection_id, external_id, object_type, op, priority, available_at
		) VALUES ($1, $2, $3, $4, 'fetch', 1, now())
		ON CONFLICT (connection_id, external_id, op) WHERE record_id IS NULL AND external_id IS NOT NULL
		DO UPDATE SET
		  priority = GREATEST(outbox.priority, EXCLUDED.priority),
		  available_at = CASE WHEN outbox.status = 'inflight' THEN outbox.available_at ELSE now() END,
		  status = CASE WHEN outbox.status = 'inflight' THEN outbox.status ELSE 'pending' END
		RETURNING `+outboxCols, in.TenantID, in.ConnectionID, in.ExternalID, in.ObjectType)
	return scanOutbox(row)
}

func (r *Repository) GetOutbox(ctx context.Context, id uuid.UUID) (Outbox, error) {
	row := r.pool.QueryRow(ctx, `SELECT `+outboxCols+` FROM outbox WHERE id = $1`, id)
	o, err := scanOutbox(row)
	return o, mapNotFound(err)
}

// Claim leases a fair batch. cursor is the last tenant id this process served.
// The zero UUID starts at the beginning of the id order. Expired inflight
// leases are returned to pending in the same call.
func (r *Repository) Claim(ctx context.Context, workerID string, cursor uuid.UUID) ([]Outbox, error) {
	if _, err := r.pool.Exec(ctx, `
		UPDATE outbox
		SET status = 'pending', available_at = now(), lease_until = NULL
		WHERE status = 'inflight' AND lease_until IS NOT NULL AND lease_until < now()`); err != nil {
		return nil, err
	}
	rows, err := r.pool.Query(ctx, claimSQL, workerID, cursor)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Outbox
	for rows.Next() {
		o, err := scanOutbox(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// Complete deletes the dirty row when the canonical version is still the one
// that was claimed. A false deleted means the version moved and the caller
// should reschedule.
func (r *Repository) Complete(ctx context.Context, id uuid.UUID, stateVersion int64) (bool, error) {
	tag, err := r.pool.Exec(ctx, `
		DELETE FROM outbox WHERE id = $1 AND state_version = $2 AND status = 'inflight'`, id, stateVersion)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (r *Repository) Reschedule(ctx context.Context, id uuid.UUID, availableAt time.Time, incAttempt int, lastError string) error {
	tag, err := r.pool.Exec(ctx, `
		UPDATE outbox
		SET status = 'pending', available_at = $2, attempt = attempt + $3,
		    last_error = $4, lease_until = NULL
		WHERE id = $1 AND status = 'inflight'`, id, availableAt, incAttempt, lastError)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (r *Repository) InsertIdempotency(ctx context.Context, tenantID uuid.UUID, scope, key, requestHash string, expiresAt time.Time) (IdempotencyKey, bool, error) {
	if expiresAt.IsZero() {
		expiresAt = time.Now().Add(14 * 24 * time.Hour)
	}
	var hash *string
	if requestHash != "" {
		hash = &requestHash
	}
	row := r.pool.QueryRow(ctx, `
		INSERT INTO idempotency_keys (tenant_id, scope, idempotency_key, request_hash, expires_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT DO NOTHING
		RETURNING tenant_id, scope, idempotency_key, request_hash, created_at, expires_at`,
		tenantID, scope, key, hash, expiresAt)
	got, err := scanIdem(row)
	if errors.Is(err, pgx.ErrNoRows) {
		existing, gerr := r.GetIdempotency(ctx, tenantID, scope, key)
		return existing, false, gerr
	}
	if err != nil {
		return IdempotencyKey{}, false, err
	}
	return got, true, nil
}

func (r *Repository) GetIdempotency(ctx context.Context, tenantID uuid.UUID, scope, key string) (IdempotencyKey, error) {
	row := r.pool.QueryRow(ctx, `
		SELECT tenant_id, scope, idempotency_key, request_hash, created_at, expires_at
		FROM idempotency_keys
		WHERE tenant_id = $1 AND scope = $2 AND idempotency_key = $3`, tenantID, scope, key)
	got, err := scanIdem(row)
	return got, mapNotFound(err)
}

const outboxCols = `id, tenant_id, connection_id, record_id, external_id, object_type, op,
	priority, status, state_version, available_at, claimed_at, claimed_by, lease_until,
	attempt, last_error, created_at, updated_at`

const claimSQL = `
WITH ready AS (
  SELECT DISTINCT tenant_id
  FROM outbox
  WHERE status = 'pending' AND available_at <= now()
),
ordered AS (
  SELECT tenant_id
  FROM ready
  ORDER BY (tenant_id <= $2), tenant_id
),
picked AS (
  SELECT q.id
  FROM ordered t
  JOIN LATERAL (
    SELECT o.id
    FROM outbox o
    JOIN crm_connections c ON c.id = o.connection_id
    WHERE o.tenant_id = t.tenant_id
      AND o.status = 'pending'
      AND o.available_at <= now()
      AND c.status = 'connected'
      AND (
        SELECT count(*) FROM outbox i
        WHERE i.connection_id = o.connection_id
          AND i.status = 'inflight'
          AND i.lease_until > now()
      ) < c.max_inflight
    ORDER BY o.priority DESC, o.available_at, o.id
    LIMIT 50
    FOR UPDATE OF o SKIP LOCKED
  ) q ON true
  LIMIT 100
)
UPDATE outbox o
SET status = 'inflight',
    claimed_by = $1,
    claimed_at = now(),
    lease_until = now() + interval '2 minutes'
FROM picked
WHERE o.id = picked.id
RETURNING o.id, o.tenant_id, o.connection_id, o.record_id, o.external_id, o.object_type, o.op,
	o.priority, o.status, o.state_version, o.available_at, o.claimed_at, o.claimed_by, o.lease_until,
	o.attempt, o.last_error, o.created_at, o.updated_at`

func scanTenant(row pgx.Row) (Tenant, error) {
	var t Tenant
	err := row.Scan(&t.ID, &t.Slug, &t.Name, &t.Status, &t.CreatedAt, &t.UpdatedAt)
	return t, err
}

func scanConnection(row pgx.Row) (Connection, error) {
	var c Connection
	err := row.Scan(&c.ID, &c.TenantID, &c.Provider, &c.ExternalAccount, &c.Status, &c.MaxInFlight, &c.CreatedAt, &c.UpdatedAt)
	return c, err
}

func scanOutbox(row pgx.Row) (Outbox, error) {
	var o Outbox
	err := row.Scan(
		&o.ID, &o.TenantID, &o.ConnectionID, &o.RecordID, &o.ExternalID,
		&o.ObjectType, &o.Op, &o.Priority, &o.Status, &o.StateVersion,
		&o.AvailableAt, &o.ClaimedAt, &o.ClaimedBy, &o.LeaseUntil,
		&o.Attempt, &o.LastError, &o.CreatedAt, &o.UpdatedAt,
	)
	return o, err
}

func scanIdem(row pgx.Row) (IdempotencyKey, error) {
	var k IdempotencyKey
	err := row.Scan(&k.TenantID, &k.Scope, &k.IdempotencyKey, &k.RequestHash, &k.CreatedAt, &k.ExpiresAt)
	return k, err
}

func mapNotFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}
