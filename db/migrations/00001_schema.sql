-- +goose Up
-- +goose StatementBegin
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
  daily_reset_at   timestamptz,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (id),
  UNIQUE (tenant_id, id),
  UNIQUE (tenant_id, provider),
  UNIQUE (provider, external_account)
);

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

CREATE TABLE inbound_events (
  id                uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id         uuid NOT NULL REFERENCES tenants (id),
  connection_id     uuid NOT NULL,
  provider_event_id text NOT NULL,
  object_type       text NOT NULL CHECK (object_type IN ('contact', 'deal', 'activity')),
  external_id       text,
  payload           jsonb NOT NULL DEFAULT '{}',
  received_at       timestamptz NOT NULL DEFAULT now(),
  applied_at        timestamptz,
  FOREIGN KEY (tenant_id, connection_id)
    REFERENCES crm_connections (tenant_id, id)
);

CREATE INDEX inbound_events_lookup_idx
  ON inbound_events (connection_id, provider_event_id);

CREATE INDEX inbound_events_unapplied_idx
  ON inbound_events (received_at)
  WHERE applied_at IS NULL;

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
  ON outbox (connection_id, external_id, op)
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
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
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
  created_at      timestamptz NOT NULL DEFAULT now()
);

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

CREATE TABLE mcp_confirmations (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  client_id       uuid NOT NULL REFERENCES mcp_clients (id),
  tenant_id       uuid NOT NULL REFERENCES tenants (id),
  tool_name       text NOT NULL,
  request_hash    bytea NOT NULL,
  state_version   bigint NOT NULL,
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
  inbound_events, outbox, idempotency_keys, dead_letters
  TO crm_worker;
GRANT INSERT, SELECT ON audit_log TO crm_worker;

GRANT SELECT ON crm_connections TO crm_webhook;
GRANT INSERT, SELECT ON inbound_events, outbox, idempotency_keys TO crm_webhook;

GRANT SELECT, INSERT, UPDATE, DELETE ON
  tenants, operators, crm_connections, credentials, sync_cursors, sync_jobs,
  field_mappings, records, record_links, record_field_state,
  dead_letters, mcp_clients, mcp_scopes, mcp_confirmations
  TO crm_api;
GRANT INSERT, SELECT ON audit_log, outbox, idempotency_keys, inbound_events TO crm_api;

GRANT SELECT ON
  records, record_links, record_field_state, field_mappings,
  crm_connections, mcp_clients, mcp_scopes, mcp_confirmations, audit_log,
  outbox, idempotency_keys
  TO crm_mcp;
GRANT INSERT, UPDATE ON records, record_field_state, mcp_confirmations TO crm_mcp;
GRANT UPDATE ON mcp_clients TO crm_mcp;
GRANT INSERT ON outbox, idempotency_keys, audit_log TO crm_mcp;

GRANT SELECT, DELETE ON
  idempotency_keys, inbound_events, dead_letters, credentials, mcp_confirmations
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
ALTER TABLE inbound_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE inbound_events FORCE ROW LEVEL SECURITY;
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

CREATE POLICY mcp_tenant ON inbound_events TO crm_mcp
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);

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

CREATE POLICY operator_all ON inbound_events TO crm_api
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

CREATE POLICY operator_all ON audit_log TO crm_api
  USING (current_setting('app.actor', true) = 'operator')
  WITH CHECK (current_setting('app.actor', true) = 'operator');
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS
  mcp_confirmations, mcp_scopes, mcp_clients, audit_log, dead_letters,
  idempotency_keys, outbox, inbound_events, record_field_state, record_links,
  records, field_mappings, sync_jobs, sync_cursors, credentials,
  crm_connections, operators, tenants CASCADE;
DROP FUNCTION IF EXISTS set_updated_at();
DROP FUNCTION IF EXISTS reject_mutation();
DROP ROLE IF EXISTS crm_mcp;
DROP ROLE IF EXISTS crm_api;
DROP ROLE IF EXISTS crm_retention;
DROP ROLE IF EXISTS crm_worker;
DROP ROLE IF EXISTS crm_webhook;
DROP ROLE IF EXISTS crm_migrator;
-- +goose StatementEnd
