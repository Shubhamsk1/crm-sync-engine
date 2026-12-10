# Low-level design

This is the contract a later implementation has to meet. Package paths, table names, queue names, and design parameters match the [high-level design](01-hld.md) and the [database design](03-database-design.md). Where a number is a tuning knob, it is the value from the high-level design and is restated here so this document can be read on its own.

Module path: `github.com/Shubhamsk1/crm-sync-engine`. Language: Go. The first code milestone vendors dependencies with `go.mod`. This milestone adds no Go files.

## Repository layout

```
cmd/
  api/             operator HTTP API
  webhook-ingress/ signature check and inbound commit
  worker/          apply, upsert, poll, Salesforce CDC
  outbox-relay/    fair publisher
  mcp/             MCP server, stdio or streamable HTTP
  migrate/         goose runner
  retention/       partition create and drop, idempotency expiry
internal/
  connector/       Connector interface, typed errors, capabilities
  hubspot/         HubSpot implementation
  salesforce/      Salesforce REST, Bulk API 2.0, CDC
  pipedrive/       Pipedrive API v2
  ratelimit/       Redis Lua token bucket, daily budget, in-flight lease
  batch/           coalesce and flush
  outbox/          claim, mark published, mark applied, sweeper
  scheduler/       deficit round-robin
  mapping/         document schema, suggester interface
  conflict/        version vectors and per-field policy
  idempotency/     key format and insert
  dlq/             write and replay
  mcpauth/         clients, scopes, confirmations
  audit/           append-only writer
  store/           pgx repositories, sqlc-generated
  queue/           AMQP topology and publisher
  crypto/          KMS envelope encryption
  observability/   OpenTelemetry and Prometheus
  faultinject/     chaos hooks, refused when CRM_SYNC_ENV=prod
  clock/           Clock interface so tests own time
db/migrations/     goose SQL, created with the first code milestone
evals/mappings/    gold mapping cases, created with the suggester
deploy/            compose, helm, terraform, created with the infra milestone
```

`webhook-ingress` and `api` are two `main` packages and two Kubernetes deployments. They can share an HTTP library under `internal/httpserver`. They do not share a process: webhook accept latency has its own SLO and must not sit behind an operator request.

The connector contract stays in `internal/connector` for the MVP. Promoting it to `pkg/connector` waits until a connector outside this repo exists. Until then, out-of-tree connectors are a non-goal.

## Design parameters

| Parameter | Value |
| --- | --- |
| Shard queues | 32, named `crm.sync.shard.00` through `crm.sync.shard.31` |
| Routing key | `t.{tenant_uuid}` |
| Delay buckets | 1s, 5s, 30s, 2m, 10m |
| Relay tick | 100 ms |
| Relay quantum | 50 messages per active tenant per tick |
| Deficit cap | 100 |
| Relay leadership | Postgres advisory lock, one active replica |
| Sweeper | `published` rows with no outcome for 60 min return to `pending` |
| Interactive priority | `priority = 1`. Alert if unapplied for 5 min |
| Batch flush | 200 ms, or `MaxBatchSize`, or 512 KB, whichever first |
| Priority-1 flush | immediate, still coalesced with an in-window sibling of the same record |
| Worker prefetch | 32 |
| Process drain on SIGTERM | 20 s, inside `terminationGracePeriodSeconds = 30` |
| Unavailable retries | 8, then dead letter |
| Rate-limit retries | do not increment the poison counter |
| Confirmation TTL | 5 min |
| HubSpot timestamp skew | 5 min |
| Healthy reconciliation poll | every 15 min |
| Fallback poll | every 60 s |
| Degraded poll | every 5 min |
| Start fraction | 0.30 of the connection max rate |
| Additive increase | 5% of max rate, at most once per 30 s clean |
| Multiplicative decrease | × 0.5 |
| Rate floor | max(0.5 rps, 5% of max rate) |
| Idempotency and inbound retention | 14 days |
| Dead-letter retention after a terminal state | 30 days |
| Audit retention | 13 months |

## Process environment

`CRM_SYNC_ENV` is required on every process and is `local` or `prod`. Unset, or any other value, exits before a port opens. `CRM_SYNC_FAULT_INJECT` set alongside `prod` exits. `CRM_SYNC_KMS_MODE=local` alongside `prod` exits. Production manifests set `CRM_SYNC_ENV` and set neither of the other two.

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
    ObjectContact  ObjectType = "contact"
    ObjectDeal     ObjectType = "deal"
    ObjectActivity ObjectType = "activity"
)

type SubscribeStyle string

const (
    SubscribeWebhook SubscribeStyle = "http_webhook"
    SubscribeStream  SubscribeStyle = "cdc_stream"
    SubscribePoll    SubscribeStyle = "poll_only"
)

type IdempotencyStyle string

const (
    IdempotencyExternalID IdempotencyStyle = "external_id"
    IdempotencySearch     IdempotencyStyle = "correlation_search"
)

type Capabilities struct {
    Provider      Provider
    Objects       []ObjectType
    MaxBatchSize  int
    MaxRatePerSec float64
    BurstCapacity float64
    MaxInFlight   int
    Window        time.Duration
    Subscribe     SubscribeStyle
    Idempotency   IdempotencyStyle
    Backfill      string // "rest" or "bulk_v2"
}

// HTTPCalls is how many request-tokens a batch of n records spends.
func (c Capabilities) HTTPCalls(records int) int {
    if records <= 0 {
        return 0
    }
    if c.MaxBatchSize <= 1 {
        return records
    }
    return (records + c.MaxBatchSize - 1) / c.MaxBatchSize
}

type Connection struct {
    ID       uuid.UUID
    TenantID uuid.UUID
    Provider Provider
    // ExternalAccount is the portal id, Salesforce org id, or Pipedrive company id.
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
    CorrelationID   string // crm_sync_engine_id when the CRM has one
    SourceUpdatedAt time.Time
    Fields          map[string]any
    Raw             json.RawMessage
}

type FetchPage struct {
    Records    []ExternalRecord
    NextCursor string
    Done       bool
}

type UpsertRecord struct {
    RecordID       uuid.UUID
    ExternalID     string
    Fields         map[string]any
    IdempotencyKey string
    Vector         conflict.VersionVector
}

type BatchUpsertRequest struct {
    Connection Connection
    Object     ObjectType
    Records    []UpsertRecord
}

type ItemResult struct {
    RecordID   uuid.UUID
    ExternalID string
    Err        error // nil on success; a *connector.Error otherwise
}

type BatchUpsertResult struct {
    Items []ItemResult
}

type SubscribeRequest struct {
    Connection Connection
    Object     ObjectType
    CallbackURL string
    Secret      string
}

type Subscription struct {
    ProviderSubscriptionID string
    Style                  SubscribeStyle
}

type WebhookRequest struct {
    ConnectionID uuid.UUID
    Headers      http.Header
    Body         []byte
    ReceivedAt   time.Time
    RequestURI   string
}

type InboundEvent struct {
    ProviderEventID string
    Object          ObjectType
    Record          ExternalRecord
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
    VerifyWebhook(ctx context.Context, req WebhookRequest) (InboundEvent, error)
    Refresh(ctx context.Context, conn Connection, cred Credential) (Credential, error)
}
```

`BatchUpsert` is the only write the worker calls. HubSpot sends one HTTP request per 100 records to the batch upsert endpoint with `idProperty=crm_sync_engine_id`. Salesforce incremental and MCP writes use sObject Collections, 200 records, upserting on `Crm_Sync_Engine_Id__c`. Salesforce backfill (`sync_jobs.kind = 'backfill'` and more than 2,000 records) uses Bulk API 2.0 and does not hold a worker in-flight slot for the whole job: the worker uploads, stores the job id on `sync_jobs`, and a later poll records per-record results. Pipedrive's `MaxBatchSize` is 1. Its `BatchUpsert` PATCHes a single record and returns an error if `len(Records) != 1`, so the worker cannot accidentally treat it as a batch endpoint. Coalescing still happens in front of that call.

`VerifyWebhook` is for HubSpot and Pipedrive. Salesforce CDC yields `InboundEvent` values from a stream client inside the worker. That client is constructed by `salesforce.OpenStream` and is not a method on the public interface, because the other two CRMs have nothing to put there. Both paths call `idempotency.InsertInbound`.

Default capabilities, used until headers override the live rate, match assumption A13 in the high-level design:

| Provider | MaxBatchSize | MaxRatePerSec | BurstCapacity | MaxInFlight | Subscribe | Idempotency | Backfill |
| --- | --- | --- | --- | --- | --- | --- | --- |
| HubSpot | 100 | 19 | 19 | 8 | `http_webhook` | `external_id` | `rest` |
| Salesforce | 200 | 10 | 10 | 10 | `cdc_stream` | `external_id` | `bulk_v2` |
| Pipedrive | 1 | 80 | 80 | 4 | `http_webhook` | `correlation_search` | `rest` |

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
    ProviderCode   string // HubSpot policyName, Salesforce errorCode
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

`Retryable` is true for `KindRateLimited`, `KindUnavailable`, and `KindConflict`. `CountsTowardDLQ` is true only for `KindUnavailable` and `KindConflict`. A 429 is backpressure, not a poison message. `KindValidation` and `KindPermanent` dead-letter on the first occurrence. `KindAuthExpired` triggers one refresh under the connection advisory lock and one retry; a second failure dead-letters and sets `crm_connections.status = 'degraded'`.

Provider mapping:

| Provider signal | Kind | Notes |
| --- | --- | --- |
| HubSpot 429 `SECONDLY`, missing `Retry-After` | `rate_limited` | `RetryAfter` = remainder of the 10 s window from `X-HubSpot-RateLimit-Interval-Milliseconds`, else 1 s |
| HubSpot 429 `DAILY` | `rate_limited`, `DailyExhausted` | `ResetAt` = next local midnight of the portal, as reported or as configured on the connection |
| HubSpot 423 | `rate_limited` | `RetryAfter` at least 2 s |
| Salesforce `REQUEST_LIMIT_EXCEEDED` | `rate_limited` | `DailyExhausted` when the Limits resource shows a spent daily allocation |
| Pipedrive 429 with burst headers | `rate_limited` | `RetryAfter` = `x-ratelimit-reset`. That header is a remaining window duration, not a Unix timestamp |
| Pipedrive 429 after the daily token budget | `rate_limited`, `DailyExhausted` | `ResetAt` = next server-midnight, stored on the connection when we learn it |
| 401 / 403 auth | `auth_expired` | 403 from a missing OAuth scope is `permanent` instead, distinguished by provider code |
| 404 | `not_found` | worker re-resolves the link once, then dead-letters |
| 409 | `conflict` | one re-fetch and one merge, then the normal attempt budget |
| 400 / 422 | `validation` | |
| 408 / 500 / 502 / 503 / 504 / net timeout | `unavailable` | |

### Webhook verification

HubSpot signature v3: HMAC-SHA256 over `method + requestURI + body + timestamp`, keyed with the app client secret, compared in constant time to `X-HubSpot-Signature-v3`. Reject when the timestamp is more than 5 minutes from `ReceivedAt`.

Pipedrive: at subscribe time we set HTTP basic auth to a random password stored as a credential row of kind `webhook_secret`. `VerifyWebhook` compares the presented password in constant time. Pipedrive's product webhook does not give us an HMAC to verify, so we do not invent one.

Both verifiers run before any database write. A failed verify increments `crm_sync_webhook_requests_total{result="unauthorized"}` and returns 401.

## Idempotency keys

| Scope | Key |
| --- | --- |
| `inbound_webhook` | `wh:{connection_id}:{provider_event_id}` when the provider sent an event id |
| `inbound_webhook` fallback | `wh:{connection_id}:{object}:{external_id}:{source_updated_at_rfc3339nano}:{sha256(body)[:16]}` |
| `outbound_upsert` | `up:{connection_id}:{object}:{record_id}:{vector_digest}` |
| `mcp_tool` | `mcp:{client_id}:{confirmation_id}` |

`vector_digest` is the first 16 hex chars of SHA-256 over the canonical JSON of the version vector plus the mapped field values. A retry of the same decision hits the same key. A newer edit produces a new key.

## Rate limiter

All mutations of a connection's bucket happen in one Redis key, `rl:{connection_id}`, inside a Lua script. Workers never grant themselves tokens locally. A process may remember a denial until `cooldown_until` so it does not hammer Redis. That cache cannot allow a call.

The bucket is a token bucket whose refill rate moves with AIMD, capped by `MaxRatePerSec` from the connector profile (later overridden by headers). Capacity equals one second of the max rate, so a HubSpot connection cannot dump a full 10-second window in one burst. The published window is still enforced by the CRM: when we cross it we get a 429, halve the rate, and wait out `RetryAfter`. Modeling every vendor window exactly is a worse bet than treating the 429 as the feedback signal, as long as the ceiling stops us from starting at 100× the published rate.

Daily budget is a second key, `rl:daily:{connection_id}`, updated from response headers and the Salesforce Limits resource. Acquire checks it first. In-flight calls can overshoot the daily mirror by at most `MaxInFlight` requests, which is the gap between "we sent" and "we read the header." That bound is accepted.

In-flight leases are a third key, a sorted set `rl:inflight:{connection_id}`, so a dead worker's lease expires instead of permanently consuming a slot.

### Acquire

```
function acquire(connection, cost, now):
    if daily.remaining < cost and daily.reset_at > now:
        return deny(wait = daily.reset_at - now, reason = daily)
    if now < bucket.cooldown_until:
        return deny(wait = bucket.cooldown_until - now, reason = cooldown)
    if now - bucket.clean_since >= 30s:
        bucket.rate = min(bucket.max_rate, bucket.rate + 0.05 * bucket.max_rate)
        bucket.clean_since = now
    elapsed = (now - bucket.ts) in seconds
    bucket.tokens = min(bucket.capacity, bucket.tokens + elapsed * bucket.rate)
    bucket.ts = now
    if bucket.tokens < cost:
        wait = ceil((cost - bucket.tokens) / bucket.rate)
        return deny(wait)
    bucket.tokens -= cost
    if not inflight.try_lease(limit = max_in_flight, lease = 60s):
        bucket.tokens += cost          -- give the tokens back
        return deny(wait = 50ms, reason = inflight)
    return allow(rate = bucket.rate)
```

Giving the tokens back if the lease fails happens inside the same Lua script. A caller that is allowed and then crashes leaks the lease until the 60-second score expires, and leaks the tokens. The leak is bounded and the next successful responses keep the AIMD loop honest.

### Penalize

```
function penalize(connection, retry_after, daily_exhausted, reset_at, now):
    if daily_exhausted:
        daily.remaining = 0
        daily.reset_at = reset_at
        return
    bucket.rate = max(bucket.min_rate, bucket.rate * 0.5)
    bucket.tokens = 0
    bucket.ts = now
    bucket.cooldown_until = now + max(retry_after, 1s)
    bucket.clean_since = now
    bucket.consecutive_429 += 1
    set rl:pause:{connection} to expire at cooldown_until
```

The pause key tells the relay to stop publishing that connection. Deficit is not consumed for a paused tenant, so they go first once the pause lifts, up to the deficit cap.

When Redis itself errors, `Acquire` returns a denial with `wait = 1s` and a metric `result="backend_down"`. It does not fall open to an in-process bucket. N replicas each running at `min_rate` would still be N times the floor, and a CRM ban costs more than a pause. The alert is `crm_sync_ratelimit_backend_errors_total`.

### Lua shape

Redis turns Lua numbers into integers. Rates are stored and returned as `%.6f` strings.

```lua
-- KEYS[1] = rl:{connection_id}
-- ARGV: now_ms, cost, default_rate, default_capacity, min_rate, max_rate, step, every_ms
local key = KEYS[1]
local now = tonumber(ARGV[1])
local cost = tonumber(ARGV[2])
local rate = tonumber(redis.call('HGET', key, 'rate'))
local tokens = tonumber(redis.call('HGET', key, 'tokens'))
local ts = tonumber(redis.call('HGET', key, 'ts_ms'))
local capacity = tonumber(redis.call('HGET', key, 'capacity'))
local cooldown = tonumber(redis.call('HGET', key, 'cooldown_until_ms')) or 0
local clean = tonumber(redis.call('HGET', key, 'clean_since_ms'))
local min_rate = tonumber(redis.call('HGET', key, 'min_rate')) or tonumber(ARGV[5])
local max_rate = tonumber(redis.call('HGET', key, 'max_rate')) or tonumber(ARGV[6])
local step = tonumber(ARGV[7])
local every = tonumber(ARGV[8])

if rate == nil then
  rate = tonumber(ARGV[3])
  capacity = tonumber(ARGV[4])
  tokens = capacity
  ts = now
  clean = now
end

if now < cooldown then
  return {0, tostring(cooldown - now), string.format('%.6f', rate)}
end

if clean ~= nil and (now - clean) >= every then
  rate = math.min(max_rate, rate + step)
  clean = now
end

local elapsed = math.max(0, now - ts) / 1000.0
tokens = math.min(capacity, tokens + (elapsed * rate))

local granted = 0
local wait_ms = 0
if tokens >= cost then
  tokens = tokens - cost
  granted = 1
else
  wait_ms = math.ceil(((cost - tokens) / rate) * 1000.0)
  if wait_ms < 1 then wait_ms = 1 end
end

redis.call('HSET', key,
  'rate', string.format('%.6f', rate),
  'tokens', string.format('%.6f', tokens),
  'ts_ms', tostring(now),
  'capacity', string.format('%.6f', capacity),
  'cooldown_until_ms', tostring(cooldown),
  'clean_since_ms', tostring(clean),
  'min_rate', string.format('%.6f', min_rate),
  'max_rate', string.format('%.6f', max_rate))
redis.call('PEXPIRE', key, 172800000)
return {granted, tostring(wait_ms), string.format('%.6f', rate)}
```

The in-flight lease script and the penalize script live next to this one in `internal/ratelimit` and are loaded with `SCRIPT LOAD` at process start. Tests run them against miniredis or a Compose Redis. A script that cannot parse is a startup failure.

## Batcher

```go
type Item struct {
    TenantID    uuid.UUID
    Connection  connector.Connection
    Object      connector.ObjectType
    Record      connector.UpsertRecord
    Priority    int
    EnqueuedAt  time.Time
}

type Batcher struct { /* groups by connection + object */ }

func (b *Batcher) Add(ctx context.Context, item Item) error
func (b *Batcher) Flush(ctx context.Context, key GroupKey) error
```

A group flushes when it holds `MaxBatchSize` records, or the oldest item is 200 ms old, or the encoded body would exceed 512 KB, or the item is priority 1. Inside a group, two items with the same `RecordID` collapse to the one whose version vector dominates, or to the later `EnqueuedAt` when they are concurrent. Collapsing is what gives Pipedrive a gain even though its batch size is 1.

The worker acquires `Capabilities.HTTPCalls(len(batch))` tokens for the group, then calls `BatchUpsert` once. Per-item errors are applied independently: a validation failure dead-letters that record, a success marks that outbox row applied, and a rate-limit on the whole HTTP call penalizes and delay-requeues every item in the call.

## Queue topology

| Name | Type | Role |
| --- | --- | --- |
| `crm.sync` | consistent-hash exchange | Routes `t.{tenant_id}` onto 32 shard queues, equal binding weight `1` |
| `crm.sync.shard.NN` | quorum queue | Work. No message TTL. `x-delivery-limit = 20`. Overflow goes to `crm.sync.broker_dlq` |
| `crm.delay.1s` and siblings | fanout exchange plus one classic queue | Queue TTL of that duration. Dead-letters to `crm.sync` with the original routing key |
| `crm.sync.broker_dlq` | quorum queue | Decode failures and delivery-limit overflows. A reaper writes `dead_letters` |

The delay exchange is fanout, and the publisher sets the routing key to `t.{tenant_id}` anyway. RabbitMQ keeps that routing key on the message. The delay queue does not set `x-dead-letter-routing-key`, so the dead-letter uses the original key and the consistent-hash exchange puts the message back on that tenant's shard. A topology test in `internal/queue` publishes to each delay exchange and asserts the message arrives on the shard for that tenant. That test is the guard against the subtlety.

Shard queues are quorum queues so an Amazon MQ node loss does not drop accepted work. Delay queues are classic queues because the TTL-plus-dead-letter pattern we run on Amazon MQ is the one AWS documents for classic queues. The Compose broker enables the consistent-hash plugin and matches this topology.

Messages are persistent. Publisher confirms are on. The relay marks `published_at` only after the confirm. The body is identifiers only:

```json
{
  "tenant_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
  "connection_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
  "outbox_id": "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
  "outbox_created_at": "2026-12-10T10:05:00Z",
  "op": "upsert",
  "attempt": 0
}
```

`op` is `apply_inbound` or `upsert`. The worker updates `outbox` with both `outbox_created_at` and `outbox_id` so the monthly partition is pruned.

## Outbox relay

```
loop every 100ms:
    if not pg_try_advisory_lock(hashtext('outbox-relay')):
        sleep, continue                         -- hot standby replica
    tenants = rows in outbox
        where status = 'pending' and available_at <= now()
        group by tenant_id
    for tenant in tenants:
        if any connection for tenant has rl:pause set and the pending rows are all for paused connections:
            skip without reducing deficit
        deficit[tenant] = min(deficit[tenant] + 50, 100)
    order tenants by deficit desc, then tenant_id
    for tenant in that order:
        n = min(deficit[tenant], pending_count, 50)
        claim n rows
            where status = 'pending' and available_at <= now()
            order by priority desc, available_at, id
            for update skip locked
        publish each, wait for confirm
        set status = 'published', published_at = now()
        deficit[tenant] -= published
        persist scheduler_state in the same transaction as the claim
```

`FOR UPDATE SKIP LOCKED` is defense in depth next to the advisory lock. The lock is what keeps two relays from both adding `quantum` to the same deficit. If the leader dies, the advisory lock releases with the session and the standby acquires it on its next tick.

The relay publishes at most 50 messages per tenant per 100 ms tick, which is 500 messages per second for a tenant that is alone. That is above the HubSpot starting rate on purpose: the limiter, not the relay, should be what slows a backfill. With several active tenants the quantum splits the tick evenly. A tenant who was idle does not bank more than `deficit cap` 100, so their return does not erase everyone else for a long stretch.

Priority 1 rows sort first inside the tenant's claim. Interactive MCP writes jump that tenant's own bulk backlog. They do not jump other tenants.

## Worker lifecycle

```
on start:
    connect postgres, redis, amqp
    load lua scripts
    declare topology is a migrate-time job, not a per-worker race
    consume crm.sync.shard.NN with manual ack and prefetch 32
    start poll loop and, for salesforce connections in cdc_stream, the stream client

on message:
    if decode fails:
        nack requeue=false                     -- broker dlq
        return
    if outbox.status is applied or dead:
        ack                                    -- duplicate delivery
        return
    if op is apply_inbound:
        run the inbound transaction below
        ack
        return
    batcher.Add(item)
    -- ack happens when the batch flushes, not when the message is buffered
    -- the buffer is bounded by prefetch

on flush:
    decision = limiter.Acquire(cost = HTTPCalls(batch))
    if denied:
        publish each item to the delay bucket >= decision.wait
        ack originals
        return
    result = connector.BatchUpsert(...)
    release inflight lease
    for item in result.Items:
        apply the retry policy below
```

Buffering unacked messages inside the batcher is safe only because prefetch is 32 and the flush interval is 200 ms. On shutdown the buffer is flushed or nacked with requeue before the process exits.

### Graceful shutdown

On SIGTERM:

1. Stop new deliveries (`basic.cancel`).
2. Stop new poll ticks.
3. Wait up to 20 s for in-flight `BatchUpsert` calls.
4. Flush the batcher. Items that have not made a CRM call are nacked with requeue.
5. Items whose CRM call finished commit their outcome, then ack.
6. Flush OpenTelemetry and exit 0.

If the 20 s elapse, the process exits anyway. Kubernetes sends SIGKILL at 30 s. A call caught in that window is the at-least-once case the idempotency key covers. `preStop` is not used to sleep; workers are not in a Service, so endpoint draining does not apply.

## Retry and backoff

| Kind | Action |
| --- | --- |
| `rate_limited`, burst | `Penalize`. Republish to the smallest delay bucket that is at least `RetryAfter`. Do not increment `x-attempt`. |
| `rate_limited`, daily | Set outbox `status=pending`, `available_at=ResetAt`. Ack the broker message. Do not increment `x-attempt`. |
| `unavailable` | Increment `x-attempt`. Under 8, delay-requeue with full jitter mapped onto a bucket: `random(0, min(10m, 500ms * 2^attempt))`. At 8, dead-letter. |
| `conflict` | Re-fetch the CRM record, run conflict resolution, retry once inside the same attempt. Then treat as `unavailable`. |
| `not_found` | Clear `record_links.external_id` and search by correlation id once. If still missing, dead-letter. |
| `auth_expired` | Refresh once under `pg_advisory_lock(connection)`. Retry the call once. Then mark the connection `degraded` and dead-letter. |
| `validation`, `permanent` | Dead-letter immediately. |

The consumer never sleeps for the backoff. The delay queue does the waiting, and the shard stays free for other tenants.

## Dead letters and replay

```go
type Letter struct {
    ID            uuid.UUID
    TenantID      uuid.UUID
    ConnectionID  uuid.UUID
    OutboxID      uuid.UUID
    Object        connector.ObjectType
    RecordID      uuid.UUID
    Reason        string // auth, validation, unavailable, not_found, broker
    Attempts      int
    LastError     string
    Status        string // open, replayed, discarded
}
```

Inserting the letter and setting `outbox.status = 'dead'` is one transaction, followed by ack. Replay is an operator call, `POST /v1/dead-letters/{id}/replay`. It inserts a new outbox row with the same idempotency key and the current field state, and sets the letter to `replayed`. The CRM call is safe because the key and the correlation id are unchanged. Discard sets `discarded` and leaves the canonical row as it is.

The broker-DLQ reaper does the same insert with `reason = broker` for messages that hit `x-delivery-limit` or failed to decode. A decoded message's body still has the outbox id, so the letter points at the row.

## Fairness, restated as the invariant

At any moment, for any two tenants with pending priority-1 rows, the relay's last tick gave them the same quantum unless one was paused or had fewer than `quantum` rows ready. A paused tenant's messages are not sitting at the head of a shard: they were moved to a delay queue, or they are waiting in Postgres with a future `available_at`. The chaos test "backfill beside interactive" asserts the invariant as a lag number, not as a particular interleaving.

## Field mapping

Mappings are YAML documents submitted to `PUT /v1/mappings/{object}`, stored as JSONB on `field_mappings.document`, and versioned. Only one row per `(tenant_id, object_type)` has `active = true`. Activation is `POST /v1/mappings/{object}/activate` and is an audited operator action. The suggester cannot call it.

```yaml
version: 1
object: contact
connectors:
  hubspot:
    object: contacts
    id_property: crm_sync_engine_id
  salesforce:
    object: Contact
    external_id_field: Crm_Sync_Engine_Id__c
  pipedrive:
    object: persons
    correlation_field: crm_sync_engine_id
fields:
  - canonical: email
    type: string
    sources:
      hubspot: properties.email
      salesforce: Email
      pipedrive: emails.0.value
    conflict: source_of_truth
    owner: hubspot
  - canonical: phone
    type: string
    sources:
      hubspot: properties.phone
      salesforce: Phone
      pipedrive: phones.0.value
    conflict: lww_version_vector
    tie_break: [source_updated_at, source_priority]
    source_priority: [salesforce, hubspot, engine]
  - canonical: name
    type: string
    sources:
      hubspot: properties.firstname
      salesforce: FirstName
      pipedrive: first_name
    conflict: lww_version_vector
    tie_break: [source_updated_at, source_priority]
    source_priority: [salesforce, hubspot, engine]
```

`owner` is a provider name in the YAML. The stored version vector does not use provider names. Two Salesforce orgs would be two sites. Vector keys are `engine` plus the `crm_connections.id` UUID. The applier resolves `owner: hubspot` to the tenant's active connection for that provider. A tenant with two connections of the same provider is rejected in the MVP (assumption A4, one pair).

Deal stage adds an enum map:

```yaml
  - canonical: stage
    type: string
    sources:
      hubspot: properties.dealstage
      salesforce: StageName
    conflict: source_of_truth
    owner: salesforce
    values:
      closed_won:
        hubspot: closedwon
        salesforce: Closed Won
      closed_lost:
        hubspot: closedlost
        salesforce: Closed Lost
```

Unknown enum values dead-letter the field update with `validation` and leave the previous canonical value in place.

Named transforms are a closed set: `owner_id_to_email`, `trim`, `lower_email`. Anything else fails mapping validation at PUT time. There is no expression language.

## Conflict resolution

A version vector maps a site id to a counter. Missing keys are 0.

```go
type SiteID string // "engine" or a connection UUID string

type VersionVector map[SiteID]uint64

type Relation int

const (
    Equal Relation = iota
    Dominates
    Dominated
    Concurrent
)

func Compare(a, b VersionVector) Relation
func Merge(a, b VersionVector) VersionVector // component-wise max
func (v VersionVector) Increment(site SiteID) VersionVector
```

`Compare` walks the union of keys. If every component of A is ≥ B and one is greater, A dominates. If each side has a component the other lacks, they are concurrent. Equal vectors are equal.

Per field, on an inbound value from site S with vector V and timestamp T:

1. If the policy is `source_of_truth` and S is not the owner and the owner has ever written (`owner component > 0`): keep the stored value, store `Merge(stored, V)`, and enqueue a correction upsert to S when the incoming value differs. The incoming write is audited as `rejected_source_of_truth`. The merged vector is what stops the same event from being reprocessed forever.
2. If the policy is `source_of_truth` and the owner has never written: accept the incoming value as provisional, store it, set `record_field_state.provisional = true`. The owner's later write replaces it.
3. If V dominates the stored vector: take the incoming value, store V.
4. If V is dominated: keep the stored value, store the merge, enqueue a correction to S when the value differs.
5. If concurrent and the policy is `lww_version_vector`: the later `source_updated_at` wins. If timestamps are equal or either is missing, the earlier entry in `source_priority` wins. If that also ties, the stored value stays. Store the merged vector either way. Audit `concurrent_tie_break`.

Clocks are the CRM's timestamps. They are only a tie-break, because skew is normal. The vector is the primary comparison.

### Worked example

Sites: HubSpot connection H, Salesforce connection S, engine E. Field `phone`, policy `lww_version_vector`, priority `[salesforce, hubspot, engine]`. Stored vectors use connection UUIDs; H and S stand in for them here.

**t0.** Imported from HubSpot at 10:00:00Z. Stored vector `{H:1, S:0, E:0}`, value `+1-111`.

**t1.** A Salesforce user edits the phone at 10:05:00Z. Salesforce last learned `{H:1, S:0, E:0}` from us and increments S. Incoming `{H:1, S:1, E:0}` dominates. Store that vector and value `+1-222`. Enqueue an upsert to HubSpot.

**t2.** The HubSpot upsert succeeds. We record `record_links.last_pushed_hash` for H. HubSpot's webhook echoes the write. The echo's values hash-equal the payload we pushed, and H's component did not move past the merge. The applier marks the inbound row applied and does not enqueue another outbound. That is echo suppression, and it is what keeps t1 from looping.

**t3.** A HubSpot edit that started from `{H:1, S:0, E:0}` arrives late, timestamp 10:04:00Z, value `+1-000`, proposed vector `{H:2, S:0, E:0}`. Compare to stored `{H:1, S:1, E:0}`: H is newer, S is older. Concurrent. The HubSpot timestamp is earlier, so the stored Salesforce value stays. Merged vector `{H:2, S:1, E:0}`. Enqueue a correction to HubSpot so `+1-000` does not remain there. Audit the tie-break.

**t4.** An MCP confirm sets `+1-333` at 10:10:00Z. The engine increments E on top of the stored vector, producing `{H:2, S:1, E:1}`, which dominates. Store it. Enqueue upserts to H and S.

Same field under `source_of_truth` with `owner: hubspot` would have rejected t1, kept `+1-111`, merged the vector to `{H:1, S:1, E:0}`, and sent a correction to Salesforce. The audit row is the only place the rejected Salesforce value is kept.

## Inbound apply transaction

```
begin
  update inbound_events
    set applied_at = now()
    where id = $id and applied_at is null
  if rowcount = 0:
    commit          -- duplicate delivery
    ack
    return
  for each mapped field:
    resolve conflict
    upsert record_field_state
  update records.canonical from the field state
  upsert record_links for the source connection
  insert outbox rows for the other connections whose values changed
  insert audit_log when the decision was a rejection or a tie-break
commit
ack
```

The outbound upsert transaction, after the CRM call, is:

```
begin
  insert idempotency_keys (scope = outbound_upsert) on conflict do nothing
  update record_links set external_id, last_pushed_hash, last_pushed_at
  update outbox set status = 'applied', applied_at = now()
    where id = $id and status = 'published'
commit
ack
```

The CRM call sits outside the transaction, before it. A crash between the call and the commit redelivers, the upsert converges, and the second commit finishes the bookkeeping. Ack is last. Ack-then-commit would be a lost outcome.

## Webhook and poll state machine

Silence is not a failure. An idle tenant produces no webhooks. The signal is a reconciliation gap: a poll page contains a record whose `source_updated_at` is newer than the cursor and whose idempotency key is not already stored.

```mermaid
stateDiagram-v2
  [*] --> subscribing
  subscribing --> webhook_healthy: register accepted
  subscribing --> polling: register rejected
  webhook_healthy --> webhook_suspect: reconciliation finds a gap
  webhook_suspect --> webhook_healthy: a later event matches and the next probe is clean
  webhook_suspect --> polling: a second consecutive gap
  webhook_healthy --> polling: subscription revoked
  polling --> webhook_healthy: register accepted and one probe is clean
  polling --> degraded: five consecutive poll errors
  degraded --> polling: a poll succeeds
```

| State | Poll interval | Webhook |
| --- | --- | --- |
| `subscribing` | 60 s, so a slow register does not open a gap | registration in flight |
| `webhook_healthy` | 15 min reconciliation | accepted |
| `webhook_suspect` | 60 s | still accepted, gap under investigation |
| `polling` | 60 s | not the source of truth |
| `degraded` | 5 min, alert open | not the source of truth |

Salesforce connections whose org has no CDC entitlement are created directly in `polling`. The state is stored on `sync_cursors.mode`.

## MCP tools

The server uses `github.com/modelcontextprotocol/go-sdk/mcp`. Tools are registered with `mcp.AddTool`. The streamable handler is `mcp.NewStreamableHTTPHandler` with `JSONResponse: true`, behind middleware that checks `Authorization: Bearer` before the SDK sees the request. Confirmation state is a Postgres row, so the deployment does not need session affinity, and the SDK's stateless mode for protocol 2026-07-28 is acceptable. Stdio uses `mcp.StdioTransport` and reads `CRM_SYNC_MCP_TOKEN` once at startup. Both transports call `mcpauth.Authorize`.

A write with `dry_run` omitted is an error. `dry_run: true` never inserts an outbox row. `dry_run: false` requires a `confirmation_id` whose stored hash equals the hash of the arguments with `confirmation_id` and `dry_run` removed, whose client and tenant match, and whose `expires_at` is in the future. The row's `consumed_at` is set in the commit transaction.

### `search_contacts`

Request:

```json
{
  "query": "ada",
  "limit": 20
}
```

`limit` defaults to 20 and caps at 50. `query` is matched as a case-insensitive prefix on `email_lower` or `name_lower` inside the client's tenant. Substring search is not supported. The SQL is in the database design.

Response:

```json
{
  "contacts": [
    {
      "id": "8f0c2c1e-1b4a-4e2a-9c1d-6a7b8c9d0e1f",
      "email": "ada@acme.test",
      "name": "Ada",
      "updated_at": "2026-12-10T10:05:00Z"
    }
  ]
}
```

Fields not on the client's allowlist are omitted. An empty allowlist, or a missing scope row, returns a tool error and an audit row with `result = denied`. The response does not include version vectors or CRM ids. Those are engine internals.

### `update_deal_stage`

Dry-run request:

```json
{
  "deal_id": "8f0c2c1e-1b4a-4e2a-9c1d-6a7b8c9d0e1f",
  "stage": "closed_won",
  "dry_run": true
}
```

Dry-run response:

```json
{
  "dry_run": true,
  "confirmation_id": "c0ffee00-0000-4000-8000-000000000001",
  "expires_at": "2026-12-10T10:15:00Z",
  "diff": {
    "stage": { "from": "qualified", "to": "closed_won" }
  },
  "destinations": ["hubspot", "salesforce"]
}
```

Confirm request:

```json
{
  "deal_id": "8f0c2c1e-1b4a-4e2a-9c1d-6a7b8c9d0e1f",
  "stage": "closed_won",
  "dry_run": false,
  "confirmation_id": "c0ffee00-0000-4000-8000-000000000001"
}
```

Confirm response:

```json
{
  "accepted": true,
  "status": "queued",
  "audit_id": "a1b2c3d4-0000-4000-8000-000000000002",
  "outbox_id": "b1b2c3d4-0000-4000-8000-000000000003"
}
```

`stage` must be a canonical value in the mapping's `values` block, and it must be on the scope's `allowed_values` when that list is non-empty. The commit increments the `engine` component of the `stage` field's vector and inserts one priority-1 outbox row per destination connection.

### `log_activity`

Dry-run request:

```json
{
  "contact_id": "8f0c2c1e-1b4a-4e2a-9c1d-6a7b8c9d0e1f",
  "deal_id": "11111111-1111-4111-8111-111111111111",
  "subject": "Call",
  "body": "Talked through renewal.",
  "occurred_at": "2026-12-10T10:00:00Z",
  "dry_run": true
}
```

The dry-run and confirm responses have the same shape as `update_deal_stage`, with `diff` showing the activity that will be created. The commit inserts a new `records` row of `object_type = activity` and priority-1 outbox rows. `body` is dropped before the preview when it is not on the allowlist, and the confirm hash is computed on the filtered arguments so a client cannot smuggle a body past the preview.

## Scopes and audit

`mcp_scopes` rows:

| Column | Meaning |
| --- | --- |
| `tool_name` | `search_contacts`, `update_deal_stage`, or `log_activity` |
| `access` | `read` or `write`. Search requires `read`. The two write tools require `write`. |
| `object_type` | `contact`, `deal`, or `activity` |
| `field_allowlist` | Canonical field names the tool may return or change |
| `allowed_values` | Optional, for `stage` |

Default deny. A client bound to tenant A cannot set `app.tenant_id` to tenant B; the middleware sets it from `mcp_clients.tenant_id` and ignores any argument.

Audit row, written in the same transaction as a commit, and in its own short transaction for a denial or a dry-run (there is no business row to couple it to, and losing a denial record is worse than a duplicate denial record, so denials use an idempotency key of `audit:{client_id}:{request_id}`):

| Field | Content |
| --- | --- |
| `actor_type` | `mcp_client` or `operator` |
| `actor_id` | client or operator UUID |
| `action` | tool name or admin action |
| `object_ref` | record id when there is one |
| `before` / `after` | allowlisted fields only |
| `dry_run` | true on a preview |
| `confirmation_id` | set on confirm |
| `trace_id` | OpenTelemetry trace id |
| `result` | `allowed`, `denied`, `preview`, `queued` |

The audit writer is the only code path that inserts into `audit_log`. The database role used by MCP has `INSERT` and `SELECT` on that table and nothing else, and a trigger rejects `UPDATE` and `DELETE` even for the table owner.

## Admin API surface

| Method and path | Effect |
| --- | --- |
| `POST /v1/tenants` | Create a tenant |
| `POST /v1/connections/oauth/start` | Return the provider authorize URL |
| `GET /v1/connections/oauth/callback` | Exchange the code, store envelope-encrypted tokens |
| `PUT /v1/mappings/{object}` | Store a new inactive version |
| `POST /v1/mappings/{object}/activate` | Flip the active version |
| `POST /v1/jobs/backfill` | Create a `sync_jobs` row of kind `backfill` |
| `POST /v1/dead-letters/{id}/replay` | Requeue as described above |
| `POST /v1/connections/{id}/pause` | Set connection status `paused`. Relay skips it. Rows stay pending. |
| `POST /v1/connections/{id}/resume` | Clear the pause |
| `GET /v1/connections/{id}/lag` | Oldest pending outbox age, cursor mode, learned rate |
| `POST /v1/mcp-clients` | Create a client, return the bearer token once |
| `GET /healthz` and `GET /readyz` | Process up, and dependencies reachable |
| `POST /webhooks/hubspot/{connection_id}` | Inbound |
| `POST /webhooks/pipedrive/{connection_id}` | Inbound |
| `POST /mcp` | Streamable HTTP MCP |
| `GET /metrics` | Prometheus, cluster-internal port 9090 only |

Operator auth is the bearer token hashed in `operators`. It is not an MCP token and it does not call tools.

## Sequence: a contact edit in HubSpot lands in Salesforce

```mermaid
sequenceDiagram
  participant HS as HubSpot
  participant WH as webhook-ingress
  participant PG as PostgreSQL
  participant RY as outbox-relay
  participant MQ as RabbitMQ
  participant WK as worker
  participant RD as Redis
  participant SF as Salesforce

  HS->>WH: POST webhook
  WH->>WH: verify signature v3
  WH->>PG: insert idempotency key, inbound_events, outbox
  PG-->>WH: commit
  WH-->>HS: 200
  RY->>PG: claim pending row, fairness quantum
  RY->>MQ: publish identifier, confirm
  RY->>PG: status published
  MQ->>WK: deliver
  WK->>PG: apply field merge, outbound outbox, applied_at
  WK->>MQ: ack
  RY->>PG: claim outbound row
  RY->>MQ: publish identifier
  MQ->>WK: deliver
  WK->>RD: acquire tokens
  RD-->>WK: granted
  WK->>SF: batch upsert by external id
  SF-->>WK: 200
  WK->>PG: link, idempotency key, status applied
  WK->>MQ: ack
```

A poll-driven change skips the first HTTP round trip and inserts the same three rows from the worker. From the relay onward the figure is the same.

## Sequence: `update_deal_stage`

```mermaid
sequenceDiagram
  participant AG as Agent
  participant MCP as mcp-server
  participant PG as PostgreSQL
  participant RY as outbox-relay
  participant WK as worker
  participant CRM as Destination CRM

  AG->>MCP: update_deal_stage dry_run true
  MCP->>PG: load deal, check scope
  MCP->>PG: insert confirmation, insert audit preview
  MCP-->>AG: confirmation_id and diff
  AG->>MCP: update_deal_stage dry_run false plus confirmation_id
  MCP->>PG: match hash, consume confirmation, write field, outbox, audit
  MCP-->>AG: status queued
  RY->>PG: claim priority 1 row
  RY->>WK: publish via RabbitMQ
  WK->>CRM: upsert stage
  WK->>PG: status applied
```

The agent's 202-equivalent is the queued response. The CRM observation is the interactive lag SLO, p95 under 120 seconds, measured by `crm_sync_sync_lag_seconds{direction="outbound"}` on priority-1 rows.

## Seams for the later harnesses

No implementations ship in the docs milestone. The types below are the contract those harnesses will code against.

### Benchmark

`internal/hubspot`, `internal/salesforce`, and `internal/pipedrive` are not used. `internal/fake.CRM` implements `connector.Connector`, enforces a token bucket with the published profile, and counts distinct correlation ids. `cmd/bench` runs two configurations, `MaxBatchSize` forced to 1, and the real `MaxBatchSize`, for a fixed number of records, and prints records per second, 429 fraction, and p99 latency. The acceptance bar from the high-level design: ratio at least 5 for HubSpot and Salesforce profiles, reported and not asserted for Pipedrive. The ramp period is excluded from the 429 fraction. The target during the measured window is under 5% 429s, because a run that "wins" by hammering the limiter is not the design.

### Chaos

`internal/faultinject` exposes:

```go
type Hooks struct {
    BeforeCRM            func(ctx context.Context, req connector.BatchUpsertRequest) error
    AfterCRMBeforeCommit func(ctx context.Context) error
    BeforeAck            func(ctx context.Context) error
    RoundTripper         http.RoundTripper
}
```

`AfterCRMBeforeCommit` returning a context cancellation simulates the kill point: the fake CRM has the record, the worker does not commit, the process stops. The suite asserts one correlation id on the fake and one `applied` outbox row after the redelivery. `RoundTripper` injects 429 with `Retry-After` and 500 at configured rates. The package's `init` check: if `CRM_SYNC_FAULT_INJECT` is set and `CRM_SYNC_ENV` is `prod` or empty, the process exits. Production manifests do not set the variable. The empty-env failure is deliberate, so a copied manifest fails closed.

### Mapping suggester

```go
type SuggestInput struct {
    Object   connector.ObjectType
    Samples  []SourceSample // already stripped of free-text notes
    Canonical []string
}

type Suggestion struct {
    Document   mapping.Document
    Confidence float64
    Notes      []string
}

type Suggester interface {
    Suggest(ctx context.Context, in SuggestInput) (Suggestion, error)
}
```

`PUT` of a suggestion stores an inactive `field_mappings` row. Activation stays on the operator route. Eval cases live in `evals/mappings/cases/*.json` with gold triples `(canonical, provider, source_path)` and a gold `owner` per field. The scorer reports precision, recall, and owner accuracy. A suggestion is eligible to be shown to an operator when held-out precision is at least 0.9. The default binary leaves `Suggester` nil and the API returns `mapping suggestions are not enabled`.

### Clock and HTTP

`clock.Clock` is passed into the limiter, the batcher, the confirmation expiry check, and the poller. Tests use a fake clock. Connectors accept an `http.RoundTripper` so the chaos tripper and the benchmark fake wrap the same seam.
