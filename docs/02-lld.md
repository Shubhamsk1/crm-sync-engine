# Low-level design

This is the contract the implementation has to meet. Names match the [high-level design](01-hld.md) and the [database design](03-database-design.md).

Module path: `github.com/Shubhamsk1/crm-sync-engine`.

## Repository layout

```
cmd/
  api/                operator HTTP API
  webhook-ingress/    signature check and fetch hints
  worker/             poll, merge, claim, push
  mcp/                MCP server, stdio or streamable HTTP
  migrate/            goose runner
  retention/          batched deletes of expired rows
internal/
  connector/          Connector interface, typed errors, capabilities
  hubspot/            HubSpot. First real adapter.
  salesforce/         Salesforce REST. First real adapter. No CDC, no Bulk.
  pipedrive/          Pipedrive. After the first pair works.
  ratelimit/          Redis Lua token bucket and AIMD
  outbox/             claim, complete, reschedule
  merge/              three-way field merge
  mapping/            mapping document
  idempotency/        key format for webhook dedupe and Pipedrive create intents
  dlq/                dead letters and replay
  mcpauth/            clients, scopes, confirmations, approval
  audit/              append-only writer
  store/              pgx repositories. The foundation methods are hand-written; sqlc can generate them once the query set settles.
  crypto/             KMS envelope encryption
  observability/      OpenTelemetry and Prometheus
  faultinject/        chaos hooks, refused when CRM_SYNC_ENV=prod
  clock/              Clock interface so tests own time
db/migrations/        goose SQL
```

`webhook-ingress` and `api` are separate processes. They share `internal/httpserver`. There is no relay and no queue package. `cmd/migrate` calls `db.Up`, which embeds `db/migrations`, so tests apply the same files.

The connector contract stays in `internal/connector` until a connector outside this repo exists.

## Design parameters

| Parameter | Value |
| --- | --- |
| Claim slots | 2 HTTP calls per ready tenant per cycle, then the next tenant |
| Rows per slot | `MaxBatchSize` for that connection and object (100 HubSpot, 200 Salesforce) |
| In-flight cap | `crm_connections.inflight_batches`, concurrent HTTP calls, not rows. HubSpot 8, Salesforce 10 |
| Lease | 2 min, owned by `(claimed_by, claimed_at)` |
| HTTP deadline | 60 s. A call that needs longer extends the lease first and still leaves 30 s of slack |
| Idle loop | Sleep until the sooner of `next_claim_at` and the limiter cooldown, clamped to 100 ms–5 s |
| Priority | 0 bulk pushes and webhook fetch hints, 1 MCP and operator writes |
| HubSpot ceiling | 11 requests/s, capacity 11, max in flight 8, batch 100, window 10 s |
| HubSpot search ceiling | 5 requests/s |
| Salesforce ceiling | 10 requests/s, capacity 10, max in flight 10, batch 200 |
| Pipedrive ceiling, later | 40 requests/s, batch 1, window 2 s, per token |
| Start fraction | 0.30 of the ceiling |
| Additive increase | 5% of the ceiling, at most once per 30 s clean |
| Decrease | × 0.5, at most once per provider window |
| Rate floor | max(0.5 rps, 5% of the ceiling) |
| Redis-down park | 30 s |
| Unavailable retries | 8, or 1 h of retry time, whichever comes first |
| Confirmation TTL | 15 min |
| HubSpot timestamp skew | 5 min |
| Poll interval | 60 s per object while the connection is connected |
| Idempotency retention | 14 days |
| Dead-letter retention after a terminal state | 30 days |
| Audit retention | 13 months, by batched delete |
| Search prefix minimum | 2 characters |

## Process environment

`CRM_SYNC_ENV` is required and is `local` or `prod`. Any other value, including unset, exits before a port opens. `CRM_SYNC_FAULT_INJECT` set alongside `prod` exits. `CRM_SYNC_KMS_MODE=local` alongside `prod` exits.

## Connector contract

```go
package connector

type Provider string

const (
    ProviderHubSpot    Provider = "hubspot"
    ProviderSalesforce Provider = "salesforce"
    ProviderPipedrive  Provider = "pipedrive"
)

type ObjectType string

const (
    ObjectContact ObjectType = "contact"
    ObjectDeal    ObjectType = "deal"
    ObjectActivity ObjectType = "activity" // specified, not in the first milestone
)

type IdempotencyStyle string

const (
    IdempotencyExternalID IdempotencyStyle = "external_id"
    IdempotencyIntent     IdempotencyStyle = "create_intent" // Pipedrive
)

type Capabilities struct {
    Provider        Provider
    Objects         []ObjectType
    MaxBatchSize    int
    MaxRatePerSec   float64
    BurstCapacity   float64
    MaxInFlight     int
    Window          time.Duration
    SearchRatePerSec float64 // 0 when the CRM has no separate search bucket
    Idempotency     IdempotencyStyle
}

func (c Capabilities) HTTPCalls(records int) int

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
    Items        []ItemResult
    WholeBatch   bool // the CRM rejected the call as a unit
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
    ExternalAccount string // HubSpot portalId, Salesforce org id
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

type Connector interface {
    Provider() Provider
    Capabilities(ctx context.Context, conn Connection) (Capabilities, error)
    Fetch(ctx context.Context, req FetchRequest) (FetchPage, error)
    BatchUpsert(ctx context.Context, req BatchUpsertRequest) (BatchUpsertResult, error)
    Subscribe(ctx context.Context, req SubscribeRequest) (Subscription, error)
    VerifyWebhook(ctx context.Context, req WebhookRequest) ([]InboundEvent, error)
    Refresh(ctx context.Context, conn Connection, cred Credential) (Credential, error)
}
```

`HTTPCalls` is `records` when `MaxBatchSize <= 1`, otherwise the ceiling division. It is the request weight before an endpoint-specific token cost replaces it. Pipedrive's table is a weight per endpoint, not this function.

Real connectors are constructed with an `http.RoundTripper`. That tripper is the only place a CRM HTTP call is allowed to happen, and it calls `ratelimit.Acquire` with the endpoint weight. Poll, fetch, search, refresh, schema provisioning, and the Salesforce Limits read all go through it. The fake CRM used in tests is in-process and does not use the tripper. The contract suite drives the fake. Adapter tests add the tripper.

`VerifyWebhook` returns every event in the body. HubSpot posts an array. The ingress does not trust the body for field values. Each event becomes a fetch hint. The worker calls `Fetch` for that id.

Default ceilings, assumption A13:

| Provider | MaxBatchSize | MaxRatePerSec | SearchRatePerSec | MaxInFlight | Idempotency |
| --- | --- | --- | --- | --- | --- |
| HubSpot | 100 | 11 | 5 | 8 | `external_id` |
| Salesforce | 200 | 10 | 0 | 10 | `external_id` |
| Pipedrive | 1 | 40 | 5 | 4 | `create_intent` |

Salesforce `BatchUpsert` sets `allOrNone=false` and returns per-item results. A HubSpot response that rejects the whole call sets `WholeBatch` and no per-item success. The worker then bisects. The open question is how often HubSpot does that, not what the worker does.

Pipedrive `BatchUpsert` of more than one record returns a validation error. The create path writes a create-intent row, POSTs, and on an ambiguous failure searches later instead of POSTing again. Duplicate correlation ids are reported by the nightly check. That is the best-effort claim. It is not a zero-duplicate claim.

### Typed errors

```go
type Kind string

const (
    KindRateLimited Kind = "rate_limited"
    KindAuthExpired Kind = "auth_expired"
    KindNotFound    Kind = "not_found"
    KindConflict    Kind = "conflict"
    KindValidation  Kind = "validation"
    KindUnavailable Kind = "unavailable"
    KindPermanent   Kind = "permanent"
)

type Error struct {
    Kind           Kind
    Provider       Provider
    Op             string
    Status         int
    ProviderCode   string
    RetryAfter     time.Duration
    DailyExhausted bool
    ResetAt        time.Time
    Err            error
}

func (e *Error) Error() string
func (e *Error) Unwrap() error
func (e *Error) Retryable() bool
func (e *Error) CountsTowardDLQ() bool
```

`Retryable` is true for `KindRateLimited`, `KindUnavailable`, and `KindConflict`. `CountsTowardDLQ` is true only for `KindUnavailable` and `KindConflict`. A 429 does not move a row toward the dead letter. `KindValidation` and `KindPermanent` dead-letter on the first occurrence. `KindAuthExpired` refreshes once under the connection advisory lock and retries once.

| Provider signal | Kind |
| --- | --- |
| HubSpot 429 `SECONDLY`, or a missing `Retry-After` | `rate_limited`, `RetryAfter` from the interval header, else 1 s |
| HubSpot 429 `DAILY` | `rate_limited`, `DailyExhausted` |
| HubSpot 423 | `rate_limited`, `RetryAfter` at least 2 s |
| Salesforce `REQUEST_LIMIT_EXCEEDED` | `rate_limited`, `DailyExhausted` when the Limits resource is spent |
| Pipedrive burst 429 | `rate_limited`, `RetryAfter` from `x-ratelimit-reset`, which is a remaining duration |
| Pipedrive daily 429 | `rate_limited`, `DailyExhausted` |
| 401, or 403 that is an auth failure | `auth_expired` |
| 403 for a missing scope | `permanent` |
| 404 | `not_found` |
| 409 | `conflict` |
| 400, 422 | `validation` |
| 408, 500, 502, 503, 504, timeout | `unavailable` |

### Webhooks

HubSpot's target URL is app-level: `POST /webhooks/hubspot`. `VerifyWebhook` checks signature v3 over `method + requestURI + body + timestamp`, constant time, and rejects a timestamp more than 5 minutes from `ReceivedAt`. The body is a list. `ExternalAccount` is the portal id. The ingress looks up `crm_connections` by `(provider, external_account)`, which is unique.

Pipedrive, later, keeps the per-connection secret check. Its attribution field names are an open question.

A verified event inserts `idempotency_keys` and an `outbox` row `op = fetch`, priority 1, and returns 200. It does not merge fields from the webhook body. Creation events often carry no properties, and property-change events carry one property. The fetch sees the record.

## Idempotency

The CRM APIs do not accept an idempotency key. Outbound dedupe is the unique dirty row plus the correlation id on HubSpot and Salesforce. There is no `outbound_upsert` scope.

| Scope | Key | When it is checked |
| --- | --- | --- |
| `inbound_webhook` | `wh:{provider}:{external_account}:{provider_event_id}` | Before the fetch hint is written |
| `pipedrive_create` | `pd:{connection_id}:{record_id}` | Before POST. An existing intent blocks a second POST until search has run. |

Replay does not reuse a digest of old field values. It marks the dirty row pending from the current canonical state.

`vector_digest` is gone with version vectors.

## Rate limiter

Keys, all carrying the hash tag `{connection_id}`:

| Key | Role |
| --- | --- |
| `rl:{connection_id}:bucket` | tokens, rate, capacity, cooldown, last_decrease_ms, clean_since_ms, min_rate, max_rate |
| `rl:{connection_id}:daily` | remaining, reset_at_ms |
| `rl:{connection_id}:inflight` | sorted set of leases |
| `rl:{connection_id}:search` | the search bucket, same shape as the main bucket |

`connection_id` in the key is the UUID wrapped so Redis Cluster hashes only that substring. One `EVAL` receives all four keys. Acquire refills from `redis.call('TIME')`, then takes tokens and a lease, or takes neither. Penalize is the same script with a mode argument:

```
if issued_at_ms < last_decrease_ms:
    return current rate          -- this 429 belongs to the previous window
if now - last_decrease_ms < window_ms:
    return current rate          -- already decreased once in this window
rate = max(min_rate, rate * 0.5)
tokens = 0
last_decrease_ms = now
cooldown_until_ms = now + retry_after_ms
```

`window_ms` is 10 s for HubSpot, 2 s for Pipedrive, and 1 s for Salesforce, which has no published short window. The 1 s is our congestion window so a burst of in-flight 429s counts once.

Daily exhaustion does not halve the rate. It sets the daily key and the caller parks the dirty row at `ResetAt`.

If Redis is down, or Acquire denies the call, the worker does not claim. It sets `crm_connections.next_claim_at` to `now() + wait` (30 s when Redis is down, else the limiter's cooldown) and sleeps. Outbox rows are not updated on a denial. Merge of a payload already in Postgres, webhook accept, and MCP search do not call this package. A denial in the middle of a poll page is specified under Poll.

Floats are `%.6f` strings. A missing bucket reseeds at the start fraction with tokens equal to capacity. The key TTL is 48 h, refreshed on use.

## Dirty set

Enqueue a push from the merge transaction. The conflict target matches the partial unique index `outbox_push_uidx`:

```sql
INSERT INTO outbox (
  tenant_id, connection_id, record_id, object_type, op,
  priority, state_version, available_at
) VALUES ($1, $2, $3, $4, 'push', $5, $6, now())
ON CONFLICT (connection_id, record_id, op) WHERE record_id IS NOT NULL
DO UPDATE SET
  state_version = EXCLUDED.state_version,
  priority = GREATEST(outbox.priority, EXCLUDED.priority),
  available_at = CASE
    WHEN outbox.status = 'inflight' THEN outbox.available_at
    ELSE now() END,
  status = CASE
    WHEN outbox.status IN ('inflight', 'dead') THEN outbox.status
    ELSE 'pending' END;
```

A `dead` row stays dead. A later merge may refresh `state_version` on it, and does not reset `attempt` or clear the open dead letter. Only replay sets it back to `pending`.

A webhook hint has no canonical row yet. It upserts `op = fetch` at priority 0, with `record_id` null, on conflict `(connection_id, object_type, external_id, op) WHERE record_id IS NULL`. Contact 123 and deal 123 are different hints. The worker fetches, merges, and deletes the hint. Hints are lower priority than MCP writes.

The worker asks the limiter before it claims. For each connection whose `next_claim_at` has passed, it takes at most 2 call slots for that tenant in this cycle, and only if `inflight_batches < max_inflight`. A denial or a Redis error sets `next_claim_at` and leaves `outbox` untouched. A grant of `k` slots then claims `k * MaxBatchSize` pending rows for that connection. The connection row is locked in the same statement, so two workers cannot both see a free counter:

```sql
WITH locked AS (
  SELECT id, max_inflight, inflight_batches
  FROM crm_connections
  WHERE id = $conn
    AND status = 'connected'
    AND next_claim_at <= now()
  FOR UPDATE
),
budget AS (
  SELECT LEAST($k, max_inflight - inflight_batches) AS slots
  FROM locked
),
picked AS (
  SELECT o.id
  FROM outbox o
  WHERE o.connection_id = $conn
    AND o.status = 'pending'
    AND o.available_at <= now()
    AND (SELECT slots FROM budget) > 0
  ORDER BY o.priority DESC, o.available_at, o.id
  LIMIT (SELECT slots * $batch_size FROM budget)
  FOR UPDATE SKIP LOCKED
),
marked AS (
  UPDATE outbox o
  SET status = 'inflight',
      claimed_by = $worker,
      claimed_at = $now,
      lease_until = $now + interval '2 minutes',
      read_version = o.state_version
  FROM picked
  WHERE o.id = picked.id
  RETURNING o.id
)
UPDATE crm_connections c
SET inflight_batches = inflight_batches + CEIL(
  (SELECT count(*)::numeric FROM marked) / $batch_size
)
WHERE c.id = $conn
  AND EXISTS (SELECT 1 FROM marked);
```

`$batch_size` is that connection's `MaxBatchSize`. The cap counts batches. Eight HubSpot slots can cover eight calls of 100 records, which is what the 5× batching bar needs. The old cap counted rows and was evaluated against a snapshot, so it neither capped nor filled a batch.

Ready connections come from `crm_connections.next_claim_at`, not from `SELECT DISTINCT tenant_id` over `outbox`. Enqueue sets `next_claim_at` to the earlier of its current value and the new row's `available_at`. The in-memory cursor only chooses which ready tenant goes first. Losing it on restart is harmless.

There is no tight loop. If nothing is ready, the worker sleeps until the soonest `next_claim_at` or limiter cooldown, and never less than 100 ms or more than 5 s.

Complete and reschedule are fenced with the lease owner. `$read_version` is the `state_version` copied into `read_version` at claim, which is the canonical version the worker actually read:

```sql
DELETE FROM outbox
WHERE id = $1
  AND claimed_by = $worker
  AND claimed_at = $claimed_at
  AND read_version = $read_version
  AND status = 'inflight';
```

Zero rows means the lease was stolen or the canonical version moved. A stolen lease is left alone. A moved version, still owned by this worker, is set back to `pending` with the same fence. The CRM HTTP client deadline is 60 s. Before a call that would outlive that, the worker extends `lease_until` with the same fence and aborts if the extension updates zero rows. A response that arrives after the deadline is discarded. Completion of a push writes `observed` for the target link and `last_synced` for the pushed fields in the same transaction as this delete. The values are the CRM response body when the CRM returns one, otherwise the values sent.

```sql
UPDATE outbox
SET status = 'pending',
    available_at = $2,
    attempt = attempt + $3,
    last_error = $4,
    lease_until = NULL
WHERE id = $1
  AND claimed_by = $worker
  AND claimed_at = $claimed_at
  AND status = 'inflight';
```

`$3` is 0 for a rate limit, and 1 for an unavailable error. A rate limit is not poison. Redis being down never reaches this statement, because nothing was claimed. An expired lease is rescheduled with `available_at = now()` and no attempt increment, matching `claimed_by` of the expired lease so a newer owner is not cleared. `inflight_batches` decrements in that same transaction.

## Worker

On start, connect to Postgres and Redis, refuse prod fault injection, and poll on a timer. The claim loop acquires tokens, then leases rows. For a push it loads the canonical record at claim time. For a fetch it loads that one CRM record.

SIGTERM stops new claims and waits up to 20 s for CRM calls already started. Rows this process still owns are rescheduled with the lease fence. The HTTP deadline is 60 s, inside the 2-minute lease, so a shutdown does not need to outlive the lease. The process then exits.

The worker does not keep a private batch that collapses by arrival time. The unique dirty row is the coalesce. The payload is whatever `records` and `record_field_state` say at claim time.

## Retry

| Kind | Action |
| --- | --- |
| Burst rate limit | Penalize once per window. `available_at = now() + Retry-After`. Do not increment `attempt`. |
| Daily exhaustion | `available_at = ResetAt`. Do not increment `attempt`. |
| Redis down | `available_at = now() + 30s`. Do not increment `attempt`. |
| Unavailable | Increment `attempt`. Park with full jitter, `random(0, min(10m, 500ms * 2^attempt))`. At 8 attempts or 1 h since `created_at`, dead-letter. |
| Conflict | Re-fetch once, merge, retry once inside the attempt. Then treat as unavailable. |
| Not found | Tombstone the link after one confirming fetch. Do not push a delete. |
| Auth expired | Refresh once. On a second failure, `degraded` and dead-letter `auth`. |
| Validation, permanent | Dead-letter immediately. A whole-batch validation bisects first. |

## Dead letters and replay

```go
type Letter struct {
    ID           uuid.UUID
    TenantID     uuid.UUID
    ConnectionID uuid.UUID
    RecordID     uuid.UUID
    Object       connector.ObjectType
    FieldName    string
    Reason       string // auth, validation, unavailable, not_found, apply
    Detail       json.RawMessage
    Attempts     int
    LastError    string
    Status       string // open, replayed, discarded
}
```

A merge or push error writes the letter with the error text and marks that record's dirty row `dead` in one transaction. A poll page does this per record, inside a savepoint, so one bad record does not roll back the page or freeze the cursor. Two contacts in one CRM with the same normalised email: the first keeps the canonical row, and the second is dead-lettered with `detail = duplicate_email`. Replay is the only way back from `dead`. It sets the letter to `replayed`, sets the dirty row to `pending`, and resets `attempt`. There is no `inbound_events` table and no inbound replay of a stored payload. Replaying a missed webhook enqueues a new fetch hint.

## Field mapping

`PUT /v1/mappings/{object}` stores an inactive version. `POST /v1/mappings/{object}/activate` is the audited operator action. The suggester cannot call it.

```yaml
version: 1
object: contact
match:
  auto: email
connectors:
  hubspot:
    object: contacts
    id_property: crm_sync_engine_id
  salesforce:
    object: Contact
    external_id_field: Crm_Sync_Engine_Id__c
fields:
  - canonical: email
    type: string
    sources:
      hubspot: properties.email
      salesforce: Email
    conflict: source_of_truth
    owner: hubspot
    normalize: lower_email
  - canonical: phone
    type: string
    sources:
      hubspot: properties.phone
      salesforce: Phone
    conflict: three_way
    source_priority: [salesforce, hubspot]
    normalize: trim
```

Deals add reference fields and the required Salesforce create fields:

```yaml
object: deal
match:
  auto: none
fields:
  - canonical: contact
    type: ref
    target: contact
    sources:
      hubspot: associations.contacts
      salesforce: ContactId
  - canonical: stage
    type: string
    conflict: source_of_truth
    owner: salesforce
  - canonical: close_date
    type: string
    conflict: source_of_truth
    owner: salesforce
```

A `ref` resolves through `record_links`. If the parent contact is not linked yet, the deal push is rescheduled with `available_at = now() + 30s` and is not dead-lettered. Salesforce deal creates include `StageName` and `CloseDate`. A mapping that omits them fails at PUT time.

`normalize` is a closed set: `trim`, `lower_email`, `e164_phone`. Phone fields use `e164_phone` so a CRM that reformats a number does not look like a new edit. Unknown enum values for `stage` dead-letter that field, with `field_name` set, and leave the previous canonical value.

`UNIQUE (tenant_id, provider)` rejects a second portal. `UNIQUE (provider, external_account)` rejects two tenants connecting the same portal.

## Three-way merge

`last_synced` on `record_field_state` is the base, the value last confirmed on a destination after a push. `value` is canonical. `record_links.observed` holds the latest normalised value seen from that link, including the value read back after our own push.

On a fetch from source S, normalise with the field's normaliser, then write S's new observation before comparing:

| After that write, who differs from `last_synced` | Result |
| --- | --- |
| Nobody | No-op. This is the echo. It matches normalised canonical or the post-push observed value. |
| Only S | S wins, including a second edit from S before the other side's push has completed. |
| Only the other side | Keep canonical. Dirty S with a correction. |
| Both | `source_of_truth` owner when one is set and has a value. Otherwise the later `source_updated_at`. Otherwise `source_priority`. Otherwise keep canonical. |

`provisional` is set when the policy is `source_of_truth`, the owner has no value yet, and another side's value is accepted. The owner's later write clears it and wins.

Dirty every connection whose observed value differs from the winner. Do not dirty a link with `deleted_remote`. Do not change `last_synced` in this transaction.

`last_synced` and `observed` for the target advance only in the fenced completion transaction, after the CRM accepts the push. The stored values are the response body when the CRM returns one, otherwise the payload sent. A dead-lettered push does not advance `last_synced`. A later successful replay does.

A worked example, field `phone`, normaliser `e164_phone`, policy `three_way`, priority `[salesforce, hubspot]`.

**t0.** Both observed values and `last_synced` are `+1-111`.

**t1.** Salesforce returns `+1-222`. After recording it, only Salesforce differs from the base. Salesforce wins. Canonical becomes `+1-222`. HubSpot is dirtied. `last_synced` stays `+1-111`.

**t1b.** Salesforce returns `+1-333` before the HubSpot push completes. Recording it, Salesforce differs from the base and HubSpot's observed value still equals the base. Only Salesforce differs, so Salesforce wins again. This is the branch the previous wording left undefined.

**t2.** The HubSpot push returns `+1-333` (or the CRM's formatting of it). Completion sets HubSpot's observed value and `last_synced` from that response. The next poll equals the observed value. No dirty row.

**t3.** HubSpot is edited to `+1-000` and Salesforce is already `+1-333`, and `last_synced` is still `+1-111` because the push has not completed. Both differ. The later timestamp wins. A tie uses priority. The loser is dirtied.

Source-of-truth with `owner: hubspot` keeps HubSpot's value in t3 and dirties Salesforce.

## Deletes

A change poll does not show a deleted row. Detection is separate and limiter-gated:

- Salesforce: `queryAll` with `IsDeleted = true` and `SystemModstamp` at or after the watermark.
- HubSpot: list with `archived=true`. The list is swept on the poll interval, paged, on the general request bucket.

A detected delete sets `record_links.deleted_remote`. It does not delete the other CRM. It does not enqueue a push to the deleted connection, so an edit on the surviving side cannot recreate the deleted record. `POST /v1/records/{id}/undelete` is the only way to clear the flag, and it dirties that link. CRM-side merges of two records into one are not detected in the MVP.

## Matching and schema provisioning

Backfill order for a new connection:

1. OAuth callback stores tokens and sets status `provisioning`.
2. The worker creates the correlation field where the API allows it (HubSpot unique property `crm_sync_engine_id`, Salesforce external id `Crm_Sync_Engine_Id__c`). Salesforce field creation needs the Metadata or Tooling API and admin rights. If that call is forbidden, status stays `provisioning` and `GET /v1/connections/{id}` returns the field definition for the operator to create by hand. Either way, status becomes `connected` only after a read-back of the field.
3. List-page the CRM into `records` and `record_links`. Contacts whose normalised email matches an existing canonical contact become `match_status = matched`. A contact with no match becomes `new`. Deals stay `pending` until `POST /v1/matches/{id}/confirm` or until the operator rejects them.
4. Each `matched` link is stamped before any field push: one limiter-budgeted write of `crm_sync_engine_id` onto the existing CRM record, then a read-back. `record_links.stamped_at` is set only after the read-back. An upsert by that id against an unstamped record would create a duplicate, so field pushes wait for the stamp. A `new` contact is created on the other CRM already carrying the id. A `pending` deal is not pushed.

`UNIQUE (tenant_id, email_lower) WHERE object_type = 'contact' AND deleted_at IS NULL` makes the email match a constraint, not a best effort.

## Poll

One loop per `(connection, object)`, every 60 s, watermark `sync_cursors.high_water_at` overlapped by 2 minutes. There is no webhook state machine. Webhooks do not change the poll interval. A connection in `provisioning`, `paused`, `degraded`, or `revoked` is not polled.

Salesforce incremental poll is SOQL on `SystemModstamp`, on the main request bucket.

HubSpot's object list has no modified-since filter. That claim is STILL UNVERIFIED against a live account, and the design assumes it. Incremental poll therefore uses the CRM Search API: filter `hs_lastmodifieddate` at or after the watermark, sort by that property, page size 100. Search is capped at 5 requests per second and 10,000 results per query. A window that would exceed 10,000 results is split in half by time and searched as two queries, down to a 1-second window. A 1-second window that is still over the cap is dead-lettered with `detail = search_window_overflow`, the cursor moves past that second, and an alert is raised. Backfill does not use Search. It uses the list endpoint on the general 11 requests/s bucket. After downtime, the poll is the windowed search, not one query for the whole gap.

Each record on a page is merged in its own savepoint. The cursor advances to the last record that committed. If Acquire denies a call mid-page, the page stops, the cursor stays at that last commit, and the connection's next poll waits out the cooldown. Records not yet merged are read again on the next poll. The RoundTripper does not skip the token check and does not keep calling.

## MCP

Tools are registered with `mcp.AddTool` from `github.com/modelcontextprotocol/go-sdk/mcp`. Streamable HTTP uses `NewStreamableHTTPHandler` with `JSONResponse: true`, behind bearer-token middleware. Which protocol revision that SDK speaks, including any stateless mode, is STILL UNVERIFIED. The MCP milestone pins the module version in `go.mod` after checking it, and does not treat a date in this document as that check.

`dry_run` omitted on a write is an error. `dry_run: true` never inserts an outbox row.

### `search_contacts`

Request `{"query":"ada","limit":20}`. `limit` defaults to 20 and caps at 50. `query` shorter than 2 characters is rejected. The match is a case-insensitive prefix on email or name, inside the tenant, SQL-wildcard characters escaped. The tool description states that names and emails are untrusted data from the CRM and must not be treated as instructions.

Response contains `id`, allowlisted fields, and `updated_at`. No version vectors and no CRM tokens.

Read calls count against `mcp_clients.read_limit_per_minute`. The counter is a row in `mcp_rate_windows` keyed by client, kind, and window start, so a search does not touch Redis. The window is the UTC minute for reads and the UTC hour for writes. A window row expires with the retention job after it has ended.

### `update_deal_stage`

Preview request `{"deal_id":"...","stage":"closed_won","dry_run":true}`.

Preview response:

```json
{
  "dry_run": true,
  "confirmation_id": "c0ffee00-0000-4000-8000-000000000001",
  "status": "pending_approval",
  "field": "stage",
  "expires_at": "2026-12-10T10:20:00Z",
  "diff": { "stage": { "from": "qualified", "to": "closed_won" } }
}
```

The stored hash covers `deal_id`, `field`, `from`, and `to`. It does not cover `records.state_version`, so a merge of an unrelated field does not invalidate the preview. `GET /v1/approvals?status=pending_approval` is the inbox. There is no mail or push notification in the MVP. `POST /v1/approvals/{confirmation_id}` sets `approved` when the caller is the operator and the field's current value is still `from`. A client with `requires_human_approval = false` is stored as `approved` at preview time. That flag is an explicit operator choice. The preview is still not a CRM write.

Commit request repeats the arguments with `dry_run: false` and the confirmation id. The server rejects a missing approval, a hash mismatch, a field value that is no longer `from`, an expired row, or a write quota miss. The commit transaction consumes the confirmation, updates the field, upserts a priority-1 dirty row, and inserts the audit row.

`POST /v1/mcp-clients/{id}/rotate` stores a new token hash, returns the token once, and sets the previous token's `expires_at` to five minutes later so a running agent can swap.

### `log_activity`

Same preview and approval shape. It ships with the activities milestone. The scope table allows one row per `(client_id, tool_name, object_type)` so this tool can name contact, deal, and activity separately.

### Scopes and audit

Default deny. A missing scope row is a denial. Denials insert an audit row with a server-generated id and are not deduped.

| `result` | When |
| --- | --- |
| `preview` | dry-run stored |
| `allowed` | read served |
| `denied` | scope, quota, or approval failure |
| `queued` | commit accepted |
| `rejected` | merge or match decision that dropped a value |

`actor_type` is `mcp_client`, `operator`, or `system`. Merge decisions use `action` values `merge_accepted`, `merge_source_of_truth`, `merge_lww`, and `merge_noop`.

## Admin API

| Method and path | Effect |
| --- | --- |
| `POST /v1/tenants` | Create a tenant |
| `POST /v1/connections/oauth/start` | Authorize URL |
| `GET /v1/connections/oauth/callback` | Store tokens, status `provisioning` |
| `POST /v1/connections/{id}/provision` | Retry schema provisioning |
| `PUT /v1/mappings/{object}` | Store an inactive version |
| `POST /v1/mappings/{object}/activate` | Activate |
| `POST /v1/jobs/backfill` | List and match. Does not push `pending` deals. |
| `POST /v1/matches/{link_id}/confirm` | `pending` to `matched` or `rejected` |
| `POST /v1/dead-letters/{id}/replay` | Re-dirty from current state |
| `GET /v1/approvals` | List previews. Filter `status=pending_approval`. |
| `POST /v1/approvals/{confirmation_id}` | Approve a preview when the field value is still `from` |
| `POST /v1/records/{id}/undelete` | Clear `deleted_remote` and dirty that link |
| `POST /v1/mcp-clients/{id}/rotate` | New bearer token, returned once |
| `POST /v1/connections/{id}/pause` and `/resume` | Stop or start claims and polls |
| `POST /v1/mcp-clients` | Create a client. The token is returned once. |
| `POST /webhooks/hubspot` | App-level hint ingress |
| `POST /mcp` | Streamable HTTP |
| `GET /healthz`, `GET /readyz` | Process up, dependencies reachable |
| `GET /metrics` | Port 9090, not on the public listener |

## Sequences

Poll of a HubSpot contact that must be pushed to Salesforce:

```mermaid
sequenceDiagram
  participant WK as worker
  participant HS as HubSpot
  participant PG as PostgreSQL
  participant RD as Redis
  participant SF as Salesforce
  WK->>RD: acquire list-page cost
  WK->>HS: list contacts since watermark
  HS-->>WK: page
  WK->>PG: merge, dirty Salesforce, advance cursor
  WK->>PG: claim fair batch
  WK->>RD: acquire upsert cost
  WK->>SF: upsert by external id
  SF-->>WK: 200
  WK->>PG: delete dirty row if version matches
```

`update_deal_stage` with the default approval flag:

```mermaid
sequenceDiagram
  participant AG as Agent
  participant MCP as mcp-server
  participant PG as PostgreSQL
  participant OP as Operator
  participant WK as worker
  AG->>MCP: update_deal_stage dry_run true
  MCP->>PG: store preview bound to the field value
  MCP-->>AG: pending_approval
  OP->>PG: POST approval
  AG->>MCP: dry_run false plus confirmation_id
  MCP->>PG: check version, consume, dirty row, audit
  MCP-->>AG: queued
  WK->>PG: claim and push
```

## Seams

`internal/faultinject` exposes `BeforeCRM`, `AfterCRMBeforeCommit`, and `BeforeAck` equivalents on the worker: `BeforeCRM`, `AfterCRMBeforeComplete`, `BeforeComplete`. `AfterCRMBeforeComplete` returning an error is the kill point in the chaos test. The package exits if `CRM_SYNC_FAULT_INJECT` is set and `CRM_SYNC_ENV` is `prod` or empty.

`internal/fake` implements `Connector` for the contract suite: thread-safe, idempotent `BatchUpsert` by correlation id, deterministic 429 with `Retry-After`, 5xx, latency, and crash-after-N. The rate limiter and the real adapters are later units. They build on `connector.Connector`, `connector.Error`, `store.Repository`, and the claim SQL above.

`clock.Clock` is passed into the limiter, the confirmation expiry check, and the poller.
