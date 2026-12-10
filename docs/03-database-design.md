# Database design

PostgreSQL 16 is the system of record. Redis holds rate-limit state that can be rebuilt. This document is the schema the goose migrations will create, the indexes and why they exist, the partition and retention rules, the transaction boundaries, and the Redis key layout. Table names here are the names used in the [high-level design](01-hld.md) and the [low-level design](02-lld.md).

Access path: `pgx/v5` with `sqlc` generating the repository methods in `internal/store`. Migrations use [goose](https://github.com/pressly/goose) v3, SQL files under `db/migrations`, embedded in `cmd/migrate`. Goose wins over golang-migrate for a boring reason: one maintained runner, a plain `goose_db_version` table, and the option to put a data backfill in a Go function beside the SQL when a later migration needs it. We do not run an ORM.

Numbers come from assumption set A in the high-level design. Year 1 is 25 tenants, 5,000,000 canonical records, 500,000 mutations per day.

## Entity relationship

Identity, connections, and configuration:

```mermaid
erDiagram
  tenants ||--o{ crm_connections : owns
  tenants ||--o{ field_mappings : configures
  tenants ||--o{ records : holds
  tenants ||--o{ mcp_clients : authorizes
  tenants ||--o| scheduler_state : schedules
  crm_connections ||--o{ credentials : seals
  crm_connections ||--o{ sync_cursors : marks
  crm_connections ||--o{ sync_jobs : runs
  records ||--o{ record_links : links
  records ||--o{ record_field_state : splits
  mcp_clients ||--o{ mcp_scopes : grants
  mcp_clients ||--o{ mcp_confirmations : confirms

  tenants {
    uuid id PK
    text slug UK
    text status
  }
  crm_connections {
    uuid id PK
    uuid tenant_id FK
    text provider
    text status
  }
  credentials {
    uuid id PK
    uuid connection_id FK
    text kind
    bytea ciphertext
  }
  sync_cursors {
    uuid id PK
    uuid connection_id FK
    text object_type
    text mode
  }
  sync_jobs {
    uuid id PK
    uuid connection_id FK
    text kind
    text status
  }
  field_mappings {
    uuid id PK
    uuid tenant_id FK
    text object_type
    int version
    boolean active
  }
  records {
    uuid id PK
    uuid tenant_id FK
    text object_type
    jsonb canonical
  }
  record_links {
    uuid id PK
    uuid record_id FK
    uuid connection_id FK
    text external_id
  }
  record_field_state {
    uuid record_id PK
    text field_name PK
    jsonb version_vector
    boolean provisional
  }
  mcp_clients {
    uuid id PK
    uuid tenant_id FK
    bytea token_hash
  }
  mcp_scopes {
    uuid id PK
    uuid client_id FK
    text tool_name
    text access
  }
  mcp_confirmations {
    uuid id PK
    uuid client_id FK
    bytea request_hash
    timestamptz expires_at
  }
  scheduler_state {
    uuid tenant_id PK
    int deficit
  }
```

Pipeline, idempotency, and audit. `outbox`, `inbound_events`, and `audit_log` are range-partitioned by month on `created_at`, so their primary key includes `created_at`.

```mermaid
erDiagram
  tenants ||--o{ inbound_events : receives
  tenants ||--o{ outbox : emits
  tenants ||--o{ idempotency_keys : dedupes
  tenants ||--o{ dead_letters : parks
  tenants ||--o{ audit_log : records
  crm_connections ||--o{ inbound_events : sources
  crm_connections ||--o{ outbox : targets

  inbound_events {
    timestamptz created_at PK
    uuid id PK
    uuid tenant_id FK
    text idempotency_key
    timestamptz applied_at
  }
  outbox {
    timestamptz created_at PK
    uuid id PK
    uuid tenant_id FK
    text status
    smallint priority
  }
  idempotency_keys {
    uuid tenant_id PK
    text scope PK
    text idempotency_key PK
    timestamptz expires_at
  }
  dead_letters {
    uuid id PK
    uuid tenant_id FK
    text reason
    text status
  }
  audit_log {
    timestamptz created_at PK
    uuid id PK
    uuid tenant_id
    text action
    text result
  }
  operators {
    uuid id PK
    bytea token_hash
  }
```

`operators` is global. There is one operator in year 1. `audit_log.tenant_id` is null only for an operator action that is not yet inside a tenant, such as a rejected admin login.

Referential integrity from `outbox` and `inbound_events` to `records` is application-enforced. A foreign key onto those partitioned tables would have to carry `created_at` into every child row, and the retention job drops partitions. The idempotency key and the `applied_at` guard are the integrity mechanism for those flows. Stable tables (`records`, `crm_connections`, `mcp_clients`, and the rest) use foreign keys.

## DDL

The block below is the logical schema. The first code milestone splits it into ordered goose files and adds a partition for each new month in the retention job rather than in a hand-edited migration. It applies on PostgreSQL 16. `gen_random_uuid()` is built in.

```sql
CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  NEW.updated_at = now();
  RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION reject_mutation()
RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'append-only table %', TG_TABLE_NAME
    USING ERRCODE = '55000';
END;
$$;

-- Creates next month's partition if it is missing. Retention calls this
-- with a timestamp 7 days ahead. v_parent is 'outbox', 'inbound_events',
-- or 'audit_log'.
CREATE OR REPLACE FUNCTION ensure_month_partition(v_parent regclass, v_ts timestamptz)
RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  v_start timestamptz := date_trunc('month', v_ts);
  v_end   timestamptz := v_start + interval '1 month';
  v_name  text := format('%s_%s', v_parent, to_char(v_start, 'YYYY_MM'));
BEGIN
  EXECUTE format(
    'CREATE TABLE IF NOT EXISTS %I PARTITION OF %s FOR VALUES FROM (%L) TO (%L)',
    v_name, v_parent, v_start, v_end
  );
END;
$$;

CREATE TABLE tenants (
  id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  slug        text NOT NULL UNIQUE,
  name        text NOT NULL,
  status      text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TRIGGER tenants_updated BEFORE UPDATE ON tenants
  FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE operators (
  id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  name        text NOT NULL,
  token_hash  bytea NOT NULL UNIQUE,
  disabled_at timestamptz,
  created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE crm_connections (
  id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id        uuid NOT NULL REFERENCES tenants (id),
  provider         text NOT NULL CHECK (provider IN ('hubspot', 'salesforce', 'pipedrive')),
  external_account text NOT NULL,
  status           text NOT NULL DEFAULT 'connected'
                     CHECK (status IN ('connected', 'paused', 'degraded', 'revoked')),
  auth_type        text NOT NULL DEFAULT 'oauth2' CHECK (auth_type IN ('oauth2')),
  scopes           text[] NOT NULL DEFAULT '{}',
  daily_reset_at   timestamptz,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, provider, external_account)
);

CREATE TRIGGER crm_connections_updated BEFORE UPDATE ON crm_connections
  FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE INDEX crm_connections_tenant_idx ON crm_connections (tenant_id);

CREATE TABLE credentials (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  connection_id   uuid NOT NULL REFERENCES crm_connections (id),
  kind            text NOT NULL CHECK (kind IN ('access_token', 'refresh_token', 'webhook_secret')),
  ciphertext      bytea NOT NULL,
  nonce           bytea NOT NULL,
  dek_ciphertext  bytea NOT NULL,
  kms_key_id      text NOT NULL,
  expires_at      timestamptz,
  created_at      timestamptz NOT NULL DEFAULT now(),
  retired_at      timestamptz
);

-- One live credential of each kind per connection.
CREATE UNIQUE INDEX credentials_live_idx
  ON credentials (connection_id, kind)
  WHERE retired_at IS NULL;

CREATE TABLE sync_cursors (
  id                   uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  connection_id        uuid NOT NULL REFERENCES crm_connections (id),
  object_type          text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  direction            text NOT NULL CHECK (direction IN ('inbound', 'outbound')),
  cursor_token         text NOT NULL DEFAULT '',
  high_water_at        timestamptz,
  mode                 text NOT NULL DEFAULT 'subscribing'
                         CHECK (mode IN (
                           'subscribing', 'webhook_healthy', 'webhook_suspect',
                           'polling', 'degraded'
                         )),
  consecutive_gaps     int NOT NULL DEFAULT 0,
  consecutive_errors   int NOT NULL DEFAULT 0,
  last_polled_at       timestamptz,
  provider_sub_id      text,
  updated_at           timestamptz NOT NULL DEFAULT now(),
  UNIQUE (connection_id, object_type, direction)
);

CREATE TRIGGER sync_cursors_updated BEFORE UPDATE ON sync_cursors
  FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE sync_jobs (
  id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id      uuid NOT NULL REFERENCES tenants (id),
  connection_id  uuid NOT NULL REFERENCES crm_connections (id),
  object_type    text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  direction      text NOT NULL CHECK (direction IN ('inbound', 'outbound')),
  kind           text NOT NULL CHECK (kind IN ('incremental', 'backfill', 'replay')),
  status         text NOT NULL DEFAULT 'pending'
                   CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'cancelled')),
  provider_job_id text,
  stats          jsonb NOT NULL DEFAULT '{}',
  error          text,
  started_at     timestamptz,
  finished_at    timestamptz,
  created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX sync_jobs_connection_open_idx
  ON sync_jobs (connection_id, created_at DESC)
  WHERE status IN ('pending', 'running');

CREATE TABLE field_mappings (
  id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id    uuid NOT NULL REFERENCES tenants (id),
  object_type  text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  version      int NOT NULL CHECK (version > 0),
  document     jsonb NOT NULL,
  active       boolean NOT NULL DEFAULT false,
  created_at   timestamptz NOT NULL DEFAULT now(),
  activated_at timestamptz,
  UNIQUE (tenant_id, object_type, version)
);

-- Partial unique indexes are the right tool for "one active row".
CREATE UNIQUE INDEX field_mappings_one_active_idx
  ON field_mappings (tenant_id, object_type)
  WHERE active;

CREATE TABLE records (
  id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id    uuid NOT NULL REFERENCES tenants (id),
  object_type  text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  canonical    jsonb NOT NULL DEFAULT '{}',
  email_lower  text GENERATED ALWAYS AS (lower(canonical->>'email')) STORED,
  name_lower   text GENERATED ALWAYS AS (lower(canonical->>'name')) STORED,
  deleted_at   timestamptz,
  created_at   timestamptz NOT NULL DEFAULT now(),
  updated_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TRIGGER records_updated BEFORE UPDATE ON records
  FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE INDEX records_tenant_object_idx ON records (tenant_id, object_type, updated_at DESC);

-- Left-anchored LIKE 'ada%' on a C-incompatible collation needs text_pattern_ops.
CREATE INDEX records_contact_email_prefix_idx
  ON records (tenant_id, email_lower text_pattern_ops)
  WHERE object_type = 'contact' AND deleted_at IS NULL;

CREATE INDEX records_contact_name_prefix_idx
  ON records (tenant_id, name_lower text_pattern_ops)
  WHERE object_type = 'contact' AND deleted_at IS NULL;

CREATE TABLE record_links (
  id                uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id         uuid NOT NULL REFERENCES tenants (id),
  record_id         uuid NOT NULL REFERENCES records (id),
  connection_id     uuid NOT NULL REFERENCES crm_connections (id),
  object_type       text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  external_id       text,
  external_updated_at timestamptz,
  last_pushed_hash  text,
  last_pushed_at    timestamptz,
  updated_at        timestamptz NOT NULL DEFAULT now(),
  UNIQUE (record_id, connection_id)
);

CREATE TRIGGER record_links_updated BEFORE UPDATE ON record_links
  FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE UNIQUE INDEX record_links_external_idx
  ON record_links (connection_id, object_type, external_id)
  WHERE external_id IS NOT NULL;

CREATE TABLE record_field_state (
  record_id        uuid NOT NULL REFERENCES records (id),
  field_name       text NOT NULL,
  value            jsonb,
  version_vector   jsonb NOT NULL DEFAULT '{}',
  source_site      text NOT NULL,
  source_updated_at timestamptz,
  provisional      boolean NOT NULL DEFAULT false,
  updated_at       timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (record_id, field_name)
);

CREATE TRIGGER record_field_state_updated BEFORE UPDATE ON record_field_state
  FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE inbound_events (
  created_at        timestamptz NOT NULL DEFAULT now(),
  id                uuid NOT NULL DEFAULT gen_random_uuid(),
  tenant_id         uuid NOT NULL REFERENCES tenants (id),
  connection_id     uuid NOT NULL,
  object_type       text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  external_id       text,
  idempotency_key   text NOT NULL,
  source_updated_at timestamptz,
  payload           jsonb NOT NULL,
  applied_at        timestamptz,
  PRIMARY KEY (created_at, id)
) PARTITION BY RANGE (created_at);

CREATE TABLE inbound_events_2026_12 PARTITION OF inbound_events
  FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');
CREATE TABLE inbound_events_2027_01 PARTITION OF inbound_events
  FOR VALUES FROM ('2027-01-01') TO ('2027-02-01');
CREATE TABLE inbound_events_default PARTITION OF inbound_events DEFAULT;

CREATE UNIQUE INDEX inbound_events_idem_idx
  ON inbound_events (tenant_id, idempotency_key, created_at);

CREATE INDEX inbound_events_unapplied_idx
  ON inbound_events (created_at)
  WHERE applied_at IS NULL;

CREATE TABLE outbox (
  created_at      timestamptz NOT NULL DEFAULT now(),
  id              uuid NOT NULL DEFAULT gen_random_uuid(),
  tenant_id       uuid NOT NULL REFERENCES tenants (id),
  connection_id   uuid NOT NULL,
  object_type     text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  op              text NOT NULL CHECK (op IN ('apply_inbound', 'upsert')),
  record_id       uuid,
  inbound_event_id uuid,
  idempotency_key text NOT NULL,
  priority        smallint NOT NULL DEFAULT 0 CHECK (priority IN (0, 1)),
  status          text NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'published', 'applied', 'dead')),
  available_at    timestamptz NOT NULL DEFAULT now(),
  published_at    timestamptz,
  applied_at      timestamptz,
  dead_at         timestamptz,
  attempt         int NOT NULL DEFAULT 0,
  trace_id        text,
  PRIMARY KEY (created_at, id)
) PARTITION BY RANGE (created_at);

CREATE TABLE outbox_2026_12 PARTITION OF outbox
  FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');
CREATE TABLE outbox_2027_01 PARTITION OF outbox
  FOR VALUES FROM ('2027-01-01') TO ('2027-02-01');
CREATE TABLE outbox_default PARTITION OF outbox DEFAULT;

-- Relay claim. Partial so applied history does not bloat the index.
CREATE INDEX outbox_pending_idx
  ON outbox (tenant_id, priority DESC, available_at, id)
  WHERE status = 'pending';

-- Sweeper: published, no outcome, older than 60 minutes.
CREATE INDEX outbox_published_idx
  ON outbox (published_at)
  WHERE status = 'published';

CREATE TABLE idempotency_keys (
  tenant_id        uuid NOT NULL REFERENCES tenants (id),
  scope            text NOT NULL CHECK (scope IN ('inbound_webhook', 'outbound_upsert', 'mcp_tool', 'audit')),
  idempotency_key  text NOT NULL,
  request_hash     text,
  response_ref     uuid,
  created_at       timestamptz NOT NULL DEFAULT now(),
  expires_at       timestamptz NOT NULL,
  PRIMARY KEY (tenant_id, scope, idempotency_key)
);

CREATE INDEX idempotency_keys_expiry_idx ON idempotency_keys (expires_at);

CREATE TABLE dead_letters (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id       uuid NOT NULL REFERENCES tenants (id),
  connection_id   uuid NOT NULL,
  outbox_created_at timestamptz,
  outbox_id       uuid,
  object_type     text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  record_id       uuid,
  reason          text NOT NULL CHECK (reason IN (
                    'auth', 'validation', 'unavailable', 'not_found', 'conflict', 'broker'
                  )),
  attempts        int NOT NULL,
  last_error      text NOT NULL,
  status          text NOT NULL DEFAULT 'open'
                    CHECK (status IN ('open', 'replayed', 'discarded')),
  first_failed_at timestamptz NOT NULL DEFAULT now(),
  last_failed_at  timestamptz NOT NULL DEFAULT now(),
  closed_at       timestamptz
);

CREATE INDEX dead_letters_open_idx
  ON dead_letters (tenant_id, first_failed_at)
  WHERE status = 'open';

CREATE TABLE audit_log (
  created_at       timestamptz NOT NULL DEFAULT now(),
  id               uuid NOT NULL DEFAULT gen_random_uuid(),
  tenant_id        uuid,
  actor_type       text NOT NULL CHECK (actor_type IN ('mcp_client', 'operator', 'system')),
  actor_id         uuid,
  action           text NOT NULL,
  object_ref       uuid,
  before_values    jsonb,
  after_values     jsonb,
  dry_run          boolean NOT NULL DEFAULT false,
  confirmation_id  uuid,
  trace_id         text,
  result           text NOT NULL CHECK (result IN ('allowed', 'denied', 'preview', 'queued', 'rejected')),
  PRIMARY KEY (created_at, id)
) PARTITION BY RANGE (created_at);

CREATE TABLE audit_log_2026_12 PARTITION OF audit_log
  FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');
CREATE TABLE audit_log_2027_01 PARTITION OF audit_log
  FOR VALUES FROM ('2027-01-01') TO ('2027-02-01');
CREATE TABLE audit_log_default PARTITION OF audit_log DEFAULT;

CREATE TRIGGER audit_log_no_update
  BEFORE UPDATE OR DELETE ON audit_log
  FOR EACH ROW EXECUTE FUNCTION reject_mutation();

CREATE INDEX audit_log_tenant_idx ON audit_log (tenant_id, created_at DESC);
CREATE INDEX audit_log_actor_idx ON audit_log (actor_type, actor_id, created_at DESC);

CREATE TABLE mcp_clients (
  id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id   uuid NOT NULL REFERENCES tenants (id),
  name        text NOT NULL,
  token_hash  bytea NOT NULL UNIQUE,
  status      text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled')),
  created_at  timestamptz NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, name)
);

CREATE TABLE mcp_scopes (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  client_id       uuid NOT NULL REFERENCES mcp_clients (id),
  tool_name       text NOT NULL CHECK (tool_name IN (
                    'search_contacts', 'update_deal_stage', 'log_activity'
                  )),
  access          text NOT NULL CHECK (access IN ('read', 'write')),
  object_type     text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  field_allowlist text[] NOT NULL DEFAULT '{}',
  allowed_values  text[] NOT NULL DEFAULT '{}',
  UNIQUE (client_id, tool_name)
);

CREATE TABLE mcp_confirmations (
  id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  client_id     uuid NOT NULL REFERENCES mcp_clients (id),
  tenant_id     uuid NOT NULL REFERENCES tenants (id),
  tool_name     text NOT NULL,
  request_hash  bytea NOT NULL,
  preview       jsonb NOT NULL,
  expires_at    timestamptz NOT NULL,
  consumed_at   timestamptz,
  created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX mcp_confirmations_open_idx
  ON mcp_confirmations (client_id, expires_at)
  WHERE consumed_at IS NULL;

CREATE TABLE scheduler_state (
  tenant_id  uuid PRIMARY KEY REFERENCES tenants (id),
  deficit    int NOT NULL DEFAULT 0 CHECK (deficit >= 0 AND deficit <= 100),
  updated_at timestamptz NOT NULL DEFAULT now()
);

-- Roles. Server roles that scan every tenant bypass RLS. The two roles that
-- take a request from outside the cluster do not.
CREATE ROLE crm_migrator NOINHERIT BYPASSRLS;
CREATE ROLE crm_webhook  NOINHERIT BYPASSRLS;
CREATE ROLE crm_worker   NOINHERIT BYPASSRLS;
CREATE ROLE crm_relay    NOINHERIT BYPASSRLS;
CREATE ROLE crm_retention NOINHERIT BYPASSRLS;
CREATE ROLE crm_api      NOINHERIT;
CREATE ROLE crm_mcp      NOINHERIT;

GRANT SELECT, INSERT, UPDATE ON
  tenants, crm_connections, credentials, sync_cursors, sync_jobs,
  field_mappings, records, record_links, record_field_state,
  inbound_events, outbox, idempotency_keys, dead_letters,
  mcp_clients, mcp_scopes, mcp_confirmations, scheduler_state
  TO crm_worker;

GRANT INSERT ON audit_log TO crm_worker;
GRANT SELECT ON audit_log TO crm_worker;

GRANT SELECT, UPDATE ON outbox, scheduler_state TO crm_relay;
GRANT SELECT ON crm_connections TO crm_relay;

GRANT INSERT ON inbound_events, outbox, idempotency_keys TO crm_webhook;
GRANT SELECT ON crm_connections, credentials TO crm_webhook;

GRANT SELECT, INSERT, UPDATE, DELETE ON
  tenants, operators, crm_connections, credentials, sync_cursors, sync_jobs,
  field_mappings, records, record_links, record_field_state,
  dead_letters, mcp_clients, mcp_scopes, mcp_confirmations
  TO crm_api;
GRANT INSERT, SELECT ON audit_log, outbox, idempotency_keys TO crm_api;

GRANT SELECT ON records, record_links, record_field_state, field_mappings,
  mcp_clients, mcp_scopes, mcp_confirmations
  TO crm_mcp;
GRANT INSERT, UPDATE ON records, record_field_state, mcp_confirmations TO crm_mcp;
GRANT INSERT ON outbox, idempotency_keys, audit_log TO crm_mcp;
GRANT SELECT ON outbox TO crm_mcp;

GRANT SELECT, DELETE ON idempotency_keys, dead_letters TO crm_retention;

-- Row level security for the two externally facing roles.
ALTER TABLE records ENABLE ROW LEVEL SECURITY;
ALTER TABLE records FORCE ROW LEVEL SECURITY;
ALTER TABLE record_links ENABLE ROW LEVEL SECURITY;
ALTER TABLE record_links FORCE ROW LEVEL SECURITY;
ALTER TABLE record_field_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE record_field_state FORCE ROW LEVEL SECURITY;
ALTER TABLE field_mappings ENABLE ROW LEVEL SECURITY;
ALTER TABLE field_mappings FORCE ROW LEVEL SECURITY;
ALTER TABLE outbox ENABLE ROW LEVEL SECURITY;
ALTER TABLE outbox FORCE ROW LEVEL SECURITY;
ALTER TABLE dead_letters ENABLE ROW LEVEL SECURITY;
ALTER TABLE dead_letters FORCE ROW LEVEL SECURITY;
ALTER TABLE mcp_clients ENABLE ROW LEVEL SECURITY;
ALTER TABLE mcp_clients FORCE ROW LEVEL SECURITY;
ALTER TABLE mcp_confirmations ENABLE ROW LEVEL SECURITY;
ALTER TABLE mcp_confirmations FORCE ROW LEVEL SECURITY;
ALTER TABLE audit_log ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_log FORCE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON records
  TO crm_api, crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY tenant_isolation ON record_links
  TO crm_api, crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY tenant_isolation ON field_mappings
  TO crm_api, crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY tenant_isolation ON outbox
  TO crm_api, crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY tenant_isolation ON dead_letters
  TO crm_api, crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY tenant_isolation ON mcp_clients
  TO crm_api, crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY tenant_isolation ON mcp_confirmations
  TO crm_api, crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

-- record_field_state has no tenant_id. A policy that subqueries records
-- recurses, because records also has RLS. record_in_tenant is the only
-- SECURITY DEFINER function in the schema. It is STABLE, takes a record id
-- and a tenant id, and returns whether that pair exists.
CREATE OR REPLACE FUNCTION record_in_tenant(p_record uuid, p_tenant uuid)
RETURNS boolean
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
  SELECT EXISTS (
    SELECT 1 FROM public.records r
    WHERE r.id = p_record AND r.tenant_id = p_tenant
  );
$$;

REVOKE ALL ON FUNCTION record_in_tenant(uuid, uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION record_in_tenant(uuid, uuid) TO crm_api, crm_mcp;
GRANT SELECT ON records TO crm_migrator;
ALTER FUNCTION record_in_tenant(uuid, uuid) OWNER TO crm_migrator;

CREATE POLICY tenant_isolation ON record_field_state
  TO crm_api, crm_mcp
  USING (record_in_tenant(record_id, nullif(current_setting('app.tenant_id', true), '')::uuid))
  WITH CHECK (record_in_tenant(record_id, nullif(current_setting('app.tenant_id', true), '')::uuid));

CREATE POLICY tenant_isolation ON audit_log
  TO crm_mcp
  USING (
    tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid
    AND actor_type = 'mcp_client'
  )
  WITH CHECK (
    tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid
    AND actor_type = 'mcp_client'
  );

-- Year 1 has a single operator. crm_api may read the audit log across tenants.
CREATE POLICY operator_read ON audit_log
  TO crm_api
  USING (true)
  WITH CHECK (true);
```

`record_in_tenant` is `SECURITY DEFINER` so the policy does not recurse through the RLS policy on `records`. It is the only definer function in the schema. The integration test for RLS uses `SET ROLE crm_mcp` and asserts an empty result when `app.tenant_id` is unset or belongs to another tenant.

## Indexes, and the query each one serves

| Index | Query |
| --- | --- |
| `crm_connections (tenant_id)` | Operator lists a tenant's connections. The webhook path uses the primary key. |
| `credentials_live_idx` | Worker loads the current access token and the current refresh token. Retired rows stay for a day so a rotation can be debugged, then retention deletes them. |
| `sync_jobs_connection_open_idx` | "Is there already a backfill running for this connection?" |
| `field_mappings_one_active_idx` | Applier loads the one active document. The partial unique index is also the invariant. |
| `records_tenant_object_idx` | Lag dashboards and operator browse, always with a tenant. |
| `records_contact_email_prefix_idx`, `records_contact_name_prefix_idx` | `search_contacts`. The predicate is `tenant_id = $1 AND object_type = 'contact' AND deleted_at IS NULL AND (email_lower LIKE $2 OR name_lower LIKE $2)` with `$2` a left-anchored pattern and `LIKE` wildcards escaped. `text_pattern_ops` makes that prefix match indexable under a non-C collation. Cap 50 rows. At 200,000 contacts per tenant (A3) a prefix of one character is the worst case and is still a single tenant's slice. |
| `record_links (record_id, connection_id)` unique | Fan-out finds the link for a destination. |
| `record_links_external_idx` | Inbound apply finds the canonical row from a CRM id. |
| `record_field_state` primary key | Conflict resolution reads and upserts one field. |
| `inbound_events_idem_idx` | A duplicate poll page finds the event. Uniqueness includes `created_at` because this table is partitioned. The non-partitioned `idempotency_keys` table is the real cross-month uniqueness barrier. |
| `inbound_events_unapplied_idx` | Sweeper metric for events whose worker never applied them. |
| `outbox_pending_idx` | Relay claim, ordered by priority then `available_at`. Partial on `status = 'pending'` so the index stays the size of the backlog, not the size of history. |
| `outbox_published_idx` | Sweeper: `status = 'published' AND published_at < now() - interval '60 minutes'`. |
| `idempotency_keys` primary key | The exactly-once database transition. |
| `idempotency_keys_expiry_idx` | Daily delete of expired keys. |
| `dead_letters_open_idx` | Operator list and the `crm_sync_dlq_rows` gauge. |
| `audit_log_tenant_idx`, `audit_log_actor_idx` | "What did this client do?" within a month partition. |
| `mcp_confirmations_open_idx` | Confirm lookup. Expired unconsumed rows are deleted by retention. |
| `mcp_clients.token_hash` unique | Bearer authentication. Comparison is on the hash. |
| `operators.token_hash` unique | Admin authentication. |

No index is created for a query that does not exist. There is no GIN index on `canonical`: search goes through the generated columns. There is no trigram index: substring search is out of scope.

## Partitioning and retention

| Table | Scheme | Retention | Why |
| --- | --- | --- | --- |
| `outbox` | Range on `created_at`, one month | 14 days | High volume, only the recent backlog and the sweeper window are operational. 14 days covers the 60-minute sweeper several times over and leaves room to debug a replay. |
| `inbound_events` | Range on `created_at`, one month | 14 days | Provider payloads are the bulky part. After apply, the canonical row is the source of truth. 14 days lets us re-drive a bad mapping across a recent backfill. |
| `audit_log` | Range on `created_at`, one month | 13 months | A12 caps the volume. Thirteen months covers a year of agent activity plus the current month. |
| `idempotency_keys` | Not partitioned | Delete where `expires_at < now()`, expiry set to 14 days at insert | The unique key has to be global across months, which rules out a monthly partition without a second lookup table. Volume at year 1 is about 500,000 inbound keys per day times 14 days, plus outbound keys of the same order: low tens of millions of narrow rows. |
| `dead_letters` | Not partitioned | 30 days after `closed_at` for `replayed` and `discarded`. `open` rows stay. | A healthy tenant produces almost none. Partitioning a table we hope stays small hides growth from the operator. |
| `credentials` | Not partitioned | Delete rows with `retired_at` older than 1 day | The live partial index is the hot path. |

The retention CronJob runs `cmd/retention` nightly. It calls `ensure_month_partition` for 7 days ahead, then `DROP TABLE` on partitions whose entire range is older than the retention window. Dropping a partition is the deletion method. A `DELETE FROM outbox WHERE created_at < ...` would fight the pending index and bloat the table. Default partitions exist so a missed month fails into a visible table instead of rejecting writes. An alert fires if the default partition is non-empty, because that means the ensure job did not run.

Broker messages include `outbox_created_at` together with `outbox_id`, so the worker's `UPDATE outbox ... WHERE created_at = $1 AND id = $2` prunes to one partition.

## Transaction boundaries

**Webhook accept.** One transaction: insert `idempotency_keys` (`scope = inbound_webhook`) `ON CONFLICT DO NOTHING`, and only if the insert happened, insert `inbound_events` and an `outbox` row with `op = apply_inbound`, `priority = 0`. Commit, then 200. A conflict commits nothing else and still returns 200. Nothing in this transaction talks to a CRM or to Redis.

**Poll page.** Same inserts, plus `UPDATE sync_cursors SET cursor_token, high_water_at, last_polled_at` in that transaction. A crash re-reads the page. The idempotency key drops duplicates.

**Inbound apply.** `UPDATE inbound_events SET applied_at = now() WHERE id = $1 AND created_at = $2 AND applied_at IS NULL`. Zero rows means a duplicate delivery: commit and ack. One row: upsert `record_field_state`, update `records.canonical`, upsert `record_links`, insert outbound `outbox` rows for destinations whose values changed, insert `audit_log` when the decision was a rejection or a tie-break. One commit. The ack happens after commit.

**MCP confirm.** Match `mcp_confirmations` (hash, client, unconsumed, unexpired). Then in one transaction: set `consumed_at`, upsert the field or insert the activity record, insert priority-1 `outbox` rows, insert `idempotency_keys` (`scope = mcp_tool`), insert `audit_log` with `result = queued`. A second confirm updates zero confirmation rows and writes nothing.

**Dry-run and denial.** Their own short transaction inserting `audit_log` (and, for a dry-run, `mcp_confirmations`). There is no outbox row. Denials also insert an `idempotency_keys` row of scope `audit` keyed by the request id, so a client retry does not multiply audit rows.

**Relay claim.** `SELECT ... FROM outbox WHERE status = 'pending' AND available_at <= now() ORDER BY priority DESC, available_at, id FOR UPDATE SKIP LOCKED`, then publish, then `UPDATE` to `published` with `published_at`. The deficit update on `scheduler_state` is in the same transaction as the claim. The AMQP publish uses publisher confirms and sits inside the transaction only in the sense that we do not commit the `published` mark before the confirm arrives. If the process dies after the broker accepted and before the commit, the sweeper returns the row to `pending` after 60 minutes and the redelivery is idempotent. Holding the transaction open across the publish is acceptable because a claim is at most 50 messages and a confirm is milliseconds. The relay does not hold it across a CRM call. The relay never makes a CRM call.

**Outbound outcome.** The CRM call is not in a database transaction. After it returns, one transaction inserts the outbound idempotency key, updates `record_links`, and sets the outbox row `applied` or writes `dead_letters` and sets the row `dead`. Then ack. Ack is strictly last.

**Pause.** `UPDATE crm_connections SET status = 'paused'` is a single statement. The relay treats `paused` like a Redis pause flag and does not claim that connection's rows. Rows remain `pending`.

## Cross-tenant statements

These are the only statements allowed to read or write more than one tenant. They run as the bypass roles. Anything else found by the store-layer test is a bug.

| Role | Statement |
| --- | --- |
| `crm_webhook` | `SELECT` `crm_connections` and `credentials` by connection id, before `app.tenant_id` is known. |
| `crm_relay` | Pending-outbox scan grouped by tenant, and the matching `scheduler_state` upsert. |
| `crm_worker` | Poll and CDC loops listing connections in `connected` status. Per-record work then carries `tenant_id` in the `WHERE` clause anyway. |
| `crm_retention` | Partition drops and expiry deletes. |
| `crm_api` | `INSERT` into `tenants` and `operators`. Audit reads. |

`crm_mcp` is absent from this list on purpose.

## Redis key design

Redis is ElastiCache for Redis, primary endpoint only. The limiter never reads a replica. Values are strings so Lua floats survive the integer conversion Redis applies to Lua numbers.

| Key | Type | Fields or score | TTL |
| --- | --- | --- | --- |
| `rl:{connection_id}` | hash | `rate`, `tokens`, `ts_ms`, `capacity`, `cooldown_until_ms`, `clean_since_ms`, `min_rate`, `max_rate`, `consecutive_429` | 48 h, refreshed on each acquire |
| `rl:daily:{connection_id}` | hash | `remaining`, `reset_at_ms` | Until `reset_at`, plus 1 h |
| `rl:inflight:{connection_id}` | zset | member is a random lease id, score is expiry epoch millis | Key TTL is twice the 60 s lease |
| `rl:pause:{connection_id}` | string | `1` | Equal to the current cooldown |

A missing `rl:{connection_id}` reseeds at the start fraction (0.30) of `max_rate`, with `tokens` set to `capacity`. That is the cold-start behavior after a flush or an expiry, and it is what makes Redis disposable. The 48-hour TTL is longer than a weekend of quiet for a connection that syncs on weekdays, so a quiet tenant does not reseed every Monday. A connection that is idle for two days reseeds, which is the safe direction.

`consecutive_429` is operational, for the dashboard. AIMD itself uses `rate`, `cooldown_until_ms`, and `clean_since_ms`, as the acquire script in the low-level design specifies.

There is no Redis key for canonical records, sessions, or idempotency. Those are Postgres.
