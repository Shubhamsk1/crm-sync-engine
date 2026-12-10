# Database design

PostgreSQL 16 is the system of record and the work queue. Redis holds rate-limit state that can be rebuilt. Migrations use goose v3, SQL files under `db/migrations`, applied by `db.Up`. Repositories are pgx in `internal/store`. `audit_log` is the only partitioned table, so retention can drop a month without a row delete. Every other table is plain.

Numbers are assumption set A in the [high-level design](01-hld.md). Year 1 is 25 tenants and 5,000,000 canonical records.

## Entity relationship

Identity and configuration:

```mermaid
erDiagram
  tenants ||--o{ crm_connections : owns
  tenants ||--o{ field_mappings : configures
  tenants ||--o{ records : holds
  tenants ||--o{ mcp_clients : authorizes
  crm_connections ||--o{ credentials : seals
  crm_connections ||--o{ sync_cursors : marks
  crm_connections ||--o{ sync_jobs : runs
  records ||--o{ record_links : links
  records ||--o{ record_field_state : splits
  mcp_clients ||--o{ mcp_scopes : grants
  mcp_clients ||--o{ mcp_confirmations : confirms
```

Queue, dedupe, and audit. `outbox` is the dirty set, not a history.

```mermaid
erDiagram
  tenants ||--o{ outbox : dirties
  tenants ||--o{ idempotency_keys : dedupes
  tenants ||--o{ dead_letters : parks
  tenants ||--o{ audit_log : records
  crm_connections ||--o{ outbox : targets
  records ||--o{ outbox : dirties
  crm_connections ||--o{ dead_letters : explains
```

`operators` is global. One operator in year 1. `audit_log.tenant_id` may be null for an operator action that is not inside a tenant, such as a rejected admin login.

## DDL

The block is the logical schema. The foundation milestone loads it through goose. It applies on PostgreSQL 16.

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
  id               uuid NOT NULL DEFAULT gen_random_uuid(),
  tenant_id        uuid NOT NULL REFERENCES tenants (id),
  provider         text NOT NULL CHECK (provider IN ('hubspot', 'salesforce', 'pipedrive')),
  external_account text NOT NULL,
  status           text NOT NULL DEFAULT 'provisioning'
                     CHECK (status IN ('provisioning', 'connected', 'paused', 'degraded', 'revoked')),
  auth_type        text NOT NULL DEFAULT 'oauth2' CHECK (auth_type = 'oauth2'),
  scopes           text[] NOT NULL DEFAULT '{}',
  max_inflight     int NOT NULL DEFAULT 8 CHECK (max_inflight > 0),
  inflight_batches int NOT NULL DEFAULT 0 CHECK (inflight_batches >= 0),
  next_claim_at    timestamptz NOT NULL DEFAULT now(),
  daily_reset_at   timestamptz,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (id),
  UNIQUE (tenant_id, id),
  UNIQUE (tenant_id, provider),
  UNIQUE (provider, external_account)
);

CREATE INDEX crm_connections_ready_idx
  ON crm_connections (next_claim_at)
  WHERE status = 'connected';

CREATE TRIGGER crm_connections_updated BEFORE UPDATE ON crm_connections
  FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE credentials (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id       uuid NOT NULL,
  connection_id   uuid NOT NULL,
  kind            text NOT NULL CHECK (kind IN ('access_token', 'refresh_token', 'webhook_secret')),
  ciphertext      bytea NOT NULL,
  nonce           bytea NOT NULL,
  dek_ciphertext  bytea NOT NULL,
  kms_key_id      text NOT NULL,
  expires_at      timestamptz,
  created_at      timestamptz NOT NULL DEFAULT now(),
  retired_at      timestamptz,
  FOREIGN KEY (tenant_id, connection_id)
    REFERENCES crm_connections (tenant_id, id)
);

CREATE UNIQUE INDEX credentials_live_idx
  ON credentials (connection_id, kind)
  WHERE retired_at IS NULL;

CREATE TABLE sync_cursors (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id       uuid NOT NULL,
  connection_id   uuid NOT NULL,
  object_type     text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  cursor_token    text NOT NULL DEFAULT '',
  high_water_at   timestamptz,
  last_polled_at  timestamptz,
  updated_at      timestamptz NOT NULL DEFAULT now(),
  UNIQUE (connection_id, object_type),
  FOREIGN KEY (tenant_id, connection_id)
    REFERENCES crm_connections (tenant_id, id)
);

CREATE TRIGGER sync_cursors_updated BEFORE UPDATE ON sync_cursors
  FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE sync_jobs (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id       uuid NOT NULL REFERENCES tenants (id),
  connection_id   uuid NOT NULL,
  object_type     text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  kind            text NOT NULL CHECK (kind IN ('backfill', 'match', 'replay', 'provision')),
  status          text NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'cancelled')),
  stats           jsonb NOT NULL DEFAULT '{}',
  error           text,
  started_at      timestamptz,
  finished_at     timestamptz,
  created_at      timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (tenant_id, connection_id)
    REFERENCES crm_connections (tenant_id, id)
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

CREATE UNIQUE INDEX field_mappings_one_active_idx
  ON field_mappings (tenant_id, object_type)
  WHERE active;

CREATE TABLE records (
  id            uuid NOT NULL DEFAULT gen_random_uuid(),
  tenant_id     uuid NOT NULL REFERENCES tenants (id),
  object_type   text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  canonical     jsonb NOT NULL DEFAULT '{}',
  state_version bigint NOT NULL DEFAULT 0,
  email_lower   text GENERATED ALWAYS AS (lower(canonical ->> 'email')) STORED,
  name_lower    text GENERATED ALWAYS AS (lower(canonical ->> 'name')) STORED,
  deleted_at    timestamptz,
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (id),
  UNIQUE (tenant_id, id)
);

CREATE TRIGGER records_updated BEFORE UPDATE ON records
  FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE UNIQUE INDEX records_contact_email_uidx
  ON records (tenant_id, email_lower)
  WHERE object_type = 'contact'
    AND deleted_at IS NULL
    AND email_lower IS NOT NULL
    AND email_lower <> '';

CREATE INDEX records_contact_email_prefix_idx
  ON records (tenant_id, email_lower text_pattern_ops)
  WHERE object_type = 'contact' AND deleted_at IS NULL;

CREATE INDEX records_contact_name_prefix_idx
  ON records (tenant_id, name_lower text_pattern_ops)
  WHERE object_type = 'contact' AND deleted_at IS NULL;

CREATE TABLE record_links (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id       uuid NOT NULL,
  record_id       uuid NOT NULL,
  connection_id   uuid NOT NULL,
  object_type     text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  external_id     text,
  match_status    text NOT NULL DEFAULT 'pending'
                    CHECK (match_status IN ('pending', 'matched', 'new', 'rejected')),
  observed        jsonb NOT NULL DEFAULT '{}',
  deleted_remote  boolean NOT NULL DEFAULT false,
  stamped_at      timestamptz,
  confirmed_at    timestamptz,
  updated_at      timestamptz NOT NULL DEFAULT now(),
  UNIQUE (record_id, connection_id),
  FOREIGN KEY (tenant_id, record_id) REFERENCES records (tenant_id, id),
  FOREIGN KEY (tenant_id, connection_id) REFERENCES crm_connections (tenant_id, id)
);

CREATE TRIGGER record_links_updated BEFORE UPDATE ON record_links
  FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE UNIQUE INDEX record_links_external_idx
  ON record_links (connection_id, object_type, external_id)
  WHERE external_id IS NOT NULL;

CREATE TABLE record_field_state (
  tenant_id            uuid NOT NULL,
  record_id            uuid NOT NULL,
  field_name           text NOT NULL,
  value                jsonb,
  last_synced          jsonb,
  source_updated_at    timestamptz,
  source_connection_id uuid,
  provisional          boolean NOT NULL DEFAULT false,
  updated_at           timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (record_id, field_name),
  FOREIGN KEY (tenant_id, record_id) REFERENCES records (tenant_id, id)
);

CREATE TRIGGER record_field_state_updated BEFORE UPDATE ON record_field_state
  FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE outbox (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id       uuid NOT NULL REFERENCES tenants (id),
  connection_id   uuid NOT NULL,
  record_id       uuid,
  external_id     text,
  object_type     text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  op              text NOT NULL CHECK (op IN ('push', 'fetch')),
  priority        smallint NOT NULL DEFAULT 0 CHECK (priority IN (0, 1)),
  status          text NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'inflight', 'dead')),
  state_version   bigint NOT NULL DEFAULT 0,
  read_version    bigint,
  available_at    timestamptz NOT NULL DEFAULT now(),
  claimed_at      timestamptz,
  claimed_by      text,
  lease_until     timestamptz,
  attempt         int NOT NULL DEFAULT 0,
  last_error      text,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (tenant_id, connection_id)
    REFERENCES crm_connections (tenant_id, id),
  FOREIGN KEY (tenant_id, record_id)
    REFERENCES records (tenant_id, id),
  CHECK (
    (op = 'push' AND record_id IS NOT NULL)
    OR (op = 'fetch' AND external_id IS NOT NULL)
  )
);

CREATE UNIQUE INDEX outbox_push_uidx
  ON outbox (connection_id, record_id, op)
  WHERE record_id IS NOT NULL;

CREATE UNIQUE INDEX outbox_fetch_uidx
  ON outbox (connection_id, object_type, external_id, op)
  WHERE record_id IS NULL AND external_id IS NOT NULL;

CREATE INDEX outbox_pending_idx
  ON outbox (tenant_id, priority DESC, available_at, id)
  WHERE status = 'pending';

CREATE INDEX outbox_inflight_conn_idx
  ON outbox (connection_id)
  WHERE status = 'inflight';

ALTER TABLE outbox SET (
  fillfactor = 80,
  autovacuum_vacuum_scale_factor = 0.05
);

CREATE TRIGGER outbox_updated BEFORE UPDATE ON outbox
  FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE idempotency_keys (
  tenant_id       uuid NOT NULL REFERENCES tenants (id),
  scope           text NOT NULL CHECK (scope IN ('inbound_webhook', 'pipedrive_create')),
  idempotency_key text NOT NULL,
  request_hash    text,
  response_ref    uuid,
  created_at      timestamptz NOT NULL DEFAULT now(),
  expires_at      timestamptz NOT NULL,
  PRIMARY KEY (tenant_id, scope, idempotency_key)
);

CREATE INDEX idempotency_keys_expiry_idx ON idempotency_keys (expires_at);

ALTER TABLE idempotency_keys SET (autovacuum_vacuum_scale_factor = 0.05);

CREATE TABLE dead_letters (
  id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id     uuid NOT NULL REFERENCES tenants (id),
  connection_id uuid NOT NULL,
  object_type   text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  record_id     uuid,
  field_name    text,
  reason        text NOT NULL CHECK (reason IN (
                  'auth', 'validation', 'unavailable', 'not_found', 'apply'
                )),
  detail        jsonb NOT NULL DEFAULT '{}',
  attempts      int NOT NULL,
  last_error    text NOT NULL,
  status        text NOT NULL DEFAULT 'open'
                  CHECK (status IN ('open', 'replayed', 'discarded')),
  first_failed_at timestamptz NOT NULL DEFAULT now(),
  last_failed_at  timestamptz NOT NULL DEFAULT now(),
  closed_at       timestamptz,
  FOREIGN KEY (tenant_id, connection_id)
    REFERENCES crm_connections (tenant_id, id)
);

CREATE INDEX dead_letters_open_idx
  ON dead_letters (tenant_id, first_failed_at)
  WHERE status = 'open';

CREATE TABLE audit_log (
  id              uuid NOT NULL DEFAULT gen_random_uuid(),
  tenant_id       uuid,
  actor_type      text NOT NULL CHECK (actor_type IN ('mcp_client', 'operator', 'system')),
  actor_id        uuid,
  action          text NOT NULL,
  object_ref      uuid,
  before_values   jsonb,
  after_values    jsonb,
  dry_run         boolean NOT NULL DEFAULT false,
  confirmation_id uuid,
  trace_id        text,
  result          text NOT NULL CHECK (result IN (
                    'allowed', 'denied', 'preview', 'queued', 'rejected'
                  )),
  created_at      timestamptz NOT NULL DEFAULT now(),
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

CREATE TRIGGER audit_log_no_truncate
  BEFORE TRUNCATE ON audit_log
  FOR EACH STATEMENT EXECUTE FUNCTION reject_mutation();

CREATE INDEX audit_log_tenant_idx ON audit_log (tenant_id, created_at DESC);
CREATE INDEX audit_log_actor_idx ON audit_log (actor_type, actor_id, created_at DESC);

CREATE TABLE mcp_clients (
  id                       uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id                uuid NOT NULL REFERENCES tenants (id),
  name                     text NOT NULL,
  token_hash               bytea NOT NULL UNIQUE,
  status                   text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled')),
  expires_at               timestamptz,
  last_used_at             timestamptz,
  requires_human_approval  boolean NOT NULL DEFAULT true,
  write_limit_per_hour     int NOT NULL DEFAULT 60 CHECK (write_limit_per_hour >= 0),
  read_limit_per_minute    int NOT NULL DEFAULT 120 CHECK (read_limit_per_minute >= 0),
  created_at               timestamptz NOT NULL DEFAULT now(),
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
  UNIQUE (client_id, tool_name, object_type)
);

CREATE TABLE mcp_rate_windows (
  client_id    uuid NOT NULL REFERENCES mcp_clients (id),
  tenant_id    uuid NOT NULL REFERENCES tenants (id),
  kind         text NOT NULL CHECK (kind IN ('read', 'write')),
  window_start timestamptz NOT NULL,
  count        int NOT NULL DEFAULT 0,
  PRIMARY KEY (client_id, kind, window_start)
);

CREATE TABLE mcp_confirmations (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  client_id       uuid NOT NULL REFERENCES mcp_clients (id),
  tenant_id       uuid NOT NULL REFERENCES tenants (id),
  tool_name       text NOT NULL,
  request_hash    bytea NOT NULL,
  field_name      text NOT NULL,
  from_value      jsonb,
  preview         jsonb NOT NULL,
  status          text NOT NULL DEFAULT 'pending_approval'
                    CHECK (status IN (
                      'pending_approval', 'approved', 'consumed', 'expired', 'rejected'
                    )),
  expires_at      timestamptz NOT NULL,
  approved_at     timestamptz,
  approved_by     uuid,
  consumed_at     timestamptz,
  created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX mcp_confirmations_open_idx
  ON mcp_confirmations (client_id, expires_at)
  WHERE consumed_at IS NULL;

CREATE ROLE crm_migrator NOINHERIT BYPASSRLS;
CREATE ROLE crm_webhook  NOINHERIT BYPASSRLS;
CREATE ROLE crm_worker   NOINHERIT BYPASSRLS;
CREATE ROLE crm_retention NOINHERIT BYPASSRLS;
CREATE ROLE crm_api NOINHERIT;
CREATE ROLE crm_mcp NOINHERIT;

GRANT SELECT, INSERT, UPDATE, DELETE ON
  tenants, crm_connections, credentials, sync_cursors, sync_jobs,
  field_mappings, records, record_links, record_field_state,
  outbox, idempotency_keys, dead_letters, mcp_rate_windows
  TO crm_worker;
GRANT INSERT, SELECT ON audit_log TO crm_worker;

GRANT SELECT, UPDATE ON crm_connections TO crm_webhook;
GRANT INSERT, UPDATE, SELECT ON outbox, idempotency_keys TO crm_webhook;

GRANT SELECT, INSERT, UPDATE, DELETE ON
  tenants, operators, crm_connections, credentials, sync_cursors, sync_jobs,
  field_mappings, records, record_links, record_field_state,
  dead_letters, mcp_clients, mcp_scopes, mcp_confirmations, mcp_rate_windows
  TO crm_api;
GRANT INSERT, UPDATE, SELECT ON outbox, idempotency_keys TO crm_api;
GRANT INSERT, SELECT ON audit_log TO crm_api;

GRANT SELECT ON
  records, record_links, record_field_state, field_mappings,
  crm_connections, mcp_clients, mcp_scopes, mcp_confirmations, audit_log,
  outbox, idempotency_keys, mcp_rate_windows
  TO crm_mcp;
GRANT INSERT, UPDATE ON records, record_field_state, mcp_confirmations, mcp_rate_windows TO crm_mcp;
GRANT UPDATE ON mcp_clients TO crm_mcp;
GRANT INSERT, UPDATE ON outbox TO crm_mcp;
GRANT INSERT ON idempotency_keys, audit_log TO crm_mcp;

GRANT SELECT, DELETE ON
  idempotency_keys, dead_letters, credentials, mcp_confirmations, mcp_rate_windows
  TO crm_retention;

ALTER TABLE tenants ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenants FORCE ROW LEVEL SECURITY;
ALTER TABLE crm_connections ENABLE ROW LEVEL SECURITY;
ALTER TABLE crm_connections FORCE ROW LEVEL SECURITY;
ALTER TABLE credentials ENABLE ROW LEVEL SECURITY;
ALTER TABLE credentials FORCE ROW LEVEL SECURITY;
ALTER TABLE sync_cursors ENABLE ROW LEVEL SECURITY;
ALTER TABLE sync_cursors FORCE ROW LEVEL SECURITY;
ALTER TABLE sync_jobs ENABLE ROW LEVEL SECURITY;
ALTER TABLE sync_jobs FORCE ROW LEVEL SECURITY;
ALTER TABLE field_mappings ENABLE ROW LEVEL SECURITY;
ALTER TABLE field_mappings FORCE ROW LEVEL SECURITY;
ALTER TABLE records ENABLE ROW LEVEL SECURITY;
ALTER TABLE records FORCE ROW LEVEL SECURITY;
ALTER TABLE record_links ENABLE ROW LEVEL SECURITY;
ALTER TABLE record_links FORCE ROW LEVEL SECURITY;
ALTER TABLE record_field_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE record_field_state FORCE ROW LEVEL SECURITY;
ALTER TABLE outbox ENABLE ROW LEVEL SECURITY;
ALTER TABLE outbox FORCE ROW LEVEL SECURITY;
ALTER TABLE idempotency_keys ENABLE ROW LEVEL SECURITY;
ALTER TABLE idempotency_keys FORCE ROW LEVEL SECURITY;
ALTER TABLE dead_letters ENABLE ROW LEVEL SECURITY;
ALTER TABLE dead_letters FORCE ROW LEVEL SECURITY;
ALTER TABLE mcp_clients ENABLE ROW LEVEL SECURITY;
ALTER TABLE mcp_clients FORCE ROW LEVEL SECURITY;
ALTER TABLE mcp_confirmations ENABLE ROW LEVEL SECURITY;
ALTER TABLE mcp_confirmations FORCE ROW LEVEL SECURITY;
ALTER TABLE mcp_rate_windows ENABLE ROW LEVEL SECURITY;
ALTER TABLE mcp_rate_windows FORCE ROW LEVEL SECURITY;
ALTER TABLE audit_log ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_log FORCE ROW LEVEL SECURITY;

CREATE POLICY mcp_tenant ON tenants TO crm_mcp
  USING (id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON crm_connections TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON credentials TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON sync_cursors TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON sync_jobs TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON field_mappings TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON records TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON record_links TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON record_field_state TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON outbox TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON idempotency_keys TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON dead_letters TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON mcp_clients TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON mcp_confirmations TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON mcp_rate_windows TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY mcp_tenant ON audit_log TO crm_mcp
  USING (
    tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid
    AND actor_type = 'mcp_client'
  )
  WITH CHECK (
    tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid
    AND actor_type = 'mcp_client'
  );

CREATE POLICY operator_all ON tenants TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON crm_connections TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON credentials TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON sync_cursors TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON sync_jobs TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON field_mappings TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON records TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON record_links TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON record_field_state TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON outbox TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON idempotency_keys TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON dead_letters TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON mcp_clients TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON mcp_confirmations TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON mcp_rate_windows TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');

CREATE POLICY operator_all ON audit_log TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');
```

`crm_mcp` has no policy that succeeds when `app.tenant_id` is unset, so a forgotten setting returns zero rows. `crm_mcp` has no `GRANT` on `credentials`, so the credentials policy is defense in depth for a later grant mistake. `crm_api` sees rows only when the session has set `app.actor=operator`. It is the operator role, not a tenant sandbox.

`crm_worker` and `crm_webhook` bypass RLS. The webhook bypass is the portal lookup plus the hint insert. The worker bypass is the cross-tenant claim. Per-record writes still carry `tenant_id`.

A fetch hint may have a null `record_id` when the external id has not been linked yet. The check constraint requires `external_id` in that case. Push rows always have `record_id`. The composite foreign key uses `MATCH SIMPLE`, so a null `record_id` is not checked against `records`.

## Indexes

| Index | Query |
| --- | --- |
| `UNIQUE (tenant_id, provider)` | One connection per provider, and the tenant's connection list. A separate tenant index would be a prefix of this one. |
| `UNIQUE (provider, external_account)` | Webhook routing. Two tenants cannot connect the same portal. |
| `credentials_live_idx` | Load the current access token and refresh token. |
| `sync_cursors` unique `(connection_id, object_type)` | The poll loop. |
| `sync_jobs_connection_open_idx` | Is a backfill already running? |
| `field_mappings_one_active_idx` | The one active mapping. The partial unique index is the invariant. |
| `records_contact_email_uidx` | Match pass. One live canonical contact per email per tenant. |
| `records_contact_email_prefix_idx`, `records_contact_name_prefix_idx` | `search_contacts`, left-anchored `LIKE`, minimum two characters. |
| `record_links` unique `(record_id, connection_id)` | Fan-out. |
| `record_links_external_idx` | Fetch by CRM id. |
| `record_field_state` primary key | Merge reads one field. |
| `crm_connections_ready_idx` | Connections whose `next_claim_at` has passed. This replaces a scan of every pending outbox row. |
| `outbox_push_uidx`, `outbox_fetch_uidx` | One dirty row per push. One fetch hint per connection, object, and external id. |
| `outbox_pending_idx` | The claim's tenant scan. |
| `outbox_inflight_conn_idx` | The in-flight cap count. |
| `idempotency_keys` primary key | Webhook dedupe and Pipedrive create intent. |
| `idempotency_keys_expiry_idx` | Batched delete. |
| `dead_letters_open_idx` | Operator list. |
| `audit_log_tenant_idx`, `audit_log_actor_idx` | "What did this client do?" |
| `mcp_clients.token_hash` | Bearer auth. |
| `mcp_confirmations_open_idx` | Approval and commit. |

`outbox` uses fillfactor 80 because status flips are updates. `outbox` and `idempotency_keys` use a tighter autovacuum scale factor so the pending index does not bloat under the claim loop. Deletes of expired idempotency keys run in batches of 5,000.

## Retention

| Table | Retention |
| --- | --- |
| `outbox` | Deleted on successful complete. `dead` rows stay until replay or discard. A merge does not set `dead` back to `pending`. |
| `idempotency_keys` | Delete where `expires_at < now()`. Callers set a 14-day expiry. |
| `dead_letters` | 30 days after `closed_at`. `open` rows stay. |
| `audit_log` | 13 months, by dropping the month partition. `crm_migrator` runs that DDL. Application roles cannot `DELETE` or `TRUNCATE`. The row trigger still rejects those. Partition drop is the one privileged retention path, and it is the reason this table is partitioned when the others are not. |
| `credentials` | Delete rows whose `retired_at` is older than 1 day. |
| `mcp_confirmations` | Delete consumed or expired rows after 7 days. |
| `mcp_rate_windows` | Delete windows that ended more than a day ago. |

`cmd/retention` runs the batched deletes nightly. The audit month partition is dropped by `crm_migrator`, which is the only role that runs that DDL.

## Transaction boundaries

**Webhook hint.** Insert `idempotency_keys` (`inbound_webhook`) `ON CONFLICT DO NOTHING RETURNING`. If a row comes back, upsert the fetch hint. That upsert is `INSERT ... ON CONFLICT DO UPDATE`, so `crm_webhook` has `UPDATE` on `outbox` as well as `INSERT` and `SELECT`. Commit, then 200.

**Poll page and merge.** Each record is its own savepoint: upsert `records`, `record_field_state`, `record_links`, and push rows. A unique-email failure or any other merge error rolls back that savepoint, writes `dead_letters`, and the page continues. The cursor advances to the last committed record. The CRM read happened before the page, through the limiter. A denial mid-page stops the page and does not advance the cursor past unmerged records.

**Claim and complete.** Acquire first. The claim statement locks `crm_connections` and updates `inflight_batches` in the same transaction as the row leases. The CRM call is outside it. Complete and reschedule match `claimed_by` and `claimed_at`. Completion also writes `last_synced` and the target's `observed`. `crm_worker` holds those privileges. It has no `UPDATE` on `mcp_clients` or `mcp_scopes`.

**MCP preview.** Insert `mcp_confirmations` and `audit_log`. No outbox row.

**Approval.** `crm_api` sets the confirmation to `approved` when `field_name`'s current value still equals `from_value`. `GET /v1/approvals` lists them.

**MCP commit.** Consume the confirmation, update the field, upsert a priority-1 push row, insert the audit row, and increment the write window in `mcp_rate_windows`. The outbox upsert needs `UPDATE` on `outbox`, which `crm_mcp` and `crm_api` (replay) both have. `crm_mcp` can `SELECT` `crm_connections` and `audit_log`.

**Replay.** Insert or update the dirty row from current canonical state and mark the letter `replayed`.

## Cross-tenant statements

| Role | Statement |
| --- | --- |
| `crm_webhook` | `SELECT` a connection by `(provider, external_account)`, then insert the hint. |
| `crm_worker` | The claim query, the lease expiry update, and the poll list of `connected` connections. |
| `crm_retention` | Batched deletes. |
| `crm_api` | Operator actions, with `app.actor=operator`. |

`crm_mcp` is not in this list.

## Redis

Redis is the limiter only. Keys and the single-script rule are in the low-level design. The hash tag is `{connection_id}`:

```
rl:{connection_id}:bucket
rl:{connection_id}:daily
rl:{connection_id}:inflight
rl:{connection_id}:search
```

A missing bucket reseeds at 30% of the ceiling. No canonical data, no idempotency, no session state.
