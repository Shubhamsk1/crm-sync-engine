# High-level design

crm-sync-engine is a multi-tenant synchronization engine for HubSpot, Salesforce, and Pipedrive, plus an MCP server that lets an AI agent read and write the synced data under a scope. PostgreSQL is the system of record. RabbitMQ moves work. Redis holds the shared rate-limit buckets. This document is the architecture. The low-level design, database design, and infrastructure design are linked at the end, and the decisions that this document depends on are recorded as ADRs.

The binding constraint is the CRM's published rate limit, not our CPU, the broker, or the database. A tenant at the top of the target range changes 100,000 records in a day. Spread over a day that is about 1.2 records per second. A HubSpot Professional private app can accept on the order of 19 requests per second, and a batch of 100 records counts as one request. The engine's job is to turn a durable, fair, idempotent stream of changes into CRM calls that stay inside those limits, including when ten tenants show up at once and when a worker dies mid-call.

## Problem

Teams that sell through more than one CRM end up with two copies of a contact, a deal stage that moved in one system and not the other, and an agent that cannot safely touch either system because the only available credential is a raw OAuth token. Point-to-point scripts handle the happy path and then double-create a record when a request times out, or they back off so hard on a 429 that every other tenant waits behind the noisy one.

This project is the reusable core for that problem, built as an open-source Go service the owner can run and put on a resume. It is not a general iPaaS. The MVP objects are contacts, deals, and activities. The MVP CRMs are HubSpot, Salesforce, and Pipedrive.

## Goals

- Sync those three objects both ways between the three CRMs, per tenant.
- Survive worker crashes, provider retries, and 429/500 responses with no lost committed write and no second CRM record for the same canonical id.
- Keep one tenant's backlog from consuming another tenant's share of workers or of a shared CRM budget.
- Let an MCP client search contacts and submit writes that are scoped, confirmed, and audited, without ever receiving a CRM token.
- Leave explicit seams for a throughput benchmark, a chaos test, and a later LLM mapping suggester. Those are specified in the low-level design and are not implemented in the docs-only milestone.

## Non-goals

- Objects other than contact, deal, and activity.
- A workflow builder, arbitrary field transforms beyond a small named set, or a script runtime.
- Live read-through from MCP search to the CRM. Search reads the canonical store. Freshness is the sync lag.
- Exactly-once execution of automations configured inside the CRM (a workflow that emails a customer when a field changes). We make our upsert converge. We do not control what the CRM does with it.
- Multi-region active-active, or an automated region failover.
- On-premises CRM deployments and private-link variants. MVP uses the public APIs over TLS.
- Out-of-tree connectors. The contract lives in `internal/connector` until it has survived a release.
- Activating an LLM-suggested mapping without a person.
- A customer-facing UI. Operators use the admin API. Agents use MCP.
- Field-level encryption of contact PII. The RDS volume is encrypted. Envelope encryption is reserved for OAuth tokens, which are the keys to the tenant's CRM. Field-level PII encryption would block the prefix indexes search depends on.

## Assumption set A

Every number in this set of documents uses one of these assumptions, or it cites a vendor's published limit. If an assumption changes, the capacity and cost sections change with it.

| Id | Assumption |
| --- | --- |
| A1 | Year-1 production is 25 active tenants. The schema, the fair scheduler, and the metric labels are sized so 200 tenants do not require a redesign. |
| A2 | A tenant in steady state produces 20,000 record mutations per day. A peak tenant, including a backfill day, produces 100,000. A mutation is one canonical record changing, however many fields moved. |
| A3 | The stored book per tenant is 200,000 canonical records. Year 1 is 5,000,000 records. The 200-tenant design target is 40,000,000 records. |
| A4 | MVP syncs one pair of CRM connections per tenant. One inbound mutation produces at most one outbound upsert. |
| A5 | At most 10 tenants run at the peak rate at the same time. Aggregate steady ingest is then about 12 mutations per second. Backfill throughput is capped per connection by the rate limiter, not by this average. |
| A6 | A new tenant may backfill 200,000 records once. HubSpot Professional at batch 100 spends 2,000 requests on that backfill, against a 625,000 request daily pool. |
| A7 | MCP traffic peaks at 20 tool calls per second across all tenants, payloads under 32 KB, page size at most 50. This is interactive agent traffic. |
| A8 | Webhook bodies are rejected above 256 KB. The p99 body is under 64 KB. Oversized objects are picked up by the reconciliation poll, which fetches by id. |
| A9 | A cost month is 730 hours. The region is us-east-1, three availability zones. |
| A10 | There is one region and no cross-region replica. Region loss is a manual restore. |
| A11 | An MVP field mapping carries 8 fields per object. |
| A12 | `audit_log` records MCP calls, denials, mapping changes, conflict decisions, dead letters, and connection lifecycle. It does not record a row per successful bulk apply. Volume stays under 100,000 rows per day across all tenants. |
| A13 | Before response headers or the Salesforce Limits resource override them, each connector starts from the default profile in the rate-limit table below. |
| A14 | The Pipedrive default daily budget assumes Growth, OAuth, and 5 seats: 30,000 × 2 × 5 = 300,000 tokens. |
| A15 | Average canonical JSON stored on a record is 4 KB. An inbound provider payload stored for 14 days averages 2 KB. |

## Requirements

### Functional

1. A tenant can connect HubSpot, Salesforce, and Pipedrive with OAuth. Tokens are stored envelope-encrypted and are never returned to an MCP client or written to a log.
2. Inbound changes arrive by webhook where the CRM has one, and by polling always. Polling is the correctness backstop, including while webhooks look healthy.
3. Outbound changes are upserts, keyed so a retry updates the same CRM record.
4. Each tenant has a versioned field mapping per object, with a per-field conflict policy.
5. A failed record lands in `dead_letters` and can be replayed after the mapping or the record is fixed. Replay reuses the idempotency key.
6. The MCP server exposes `search_contacts`, `update_deal_stage`, and `log_activity`.
7. A write tool call with `dry_run: true` returns a diff and a confirmation id. A second call with that id commits an outbox row. There is no write path around the outbox.
8. Every MCP allow, denial, dry-run, and commit appends to `audit_log`. The table rejects updates and deletes.

### Non-functional

| Quality | Target | Bound |
| --- | --- | --- |
| Webhook ingest availability | 99.9% of valid requests return non-5xx over 30 days | About 43 minutes of 5xx budget per month. Signature failures are 401s and are a separate counter. |
| Webhook accept latency | p99 under 200 ms | One in-region primary commit. No CRM call on this path. Body ≤ 256 KB (A8). |
| MCP search latency | p95 under 300 ms | Canonical store, ≤ 50 rows (A7), no CRM round trip. |
| MCP confirm latency | p95 under 400 ms | Commits the outbox and returns. The CRM has not applied the write yet. |
| Interactive apply lag | p95 under 120 s from confirm to CRM acceptance | The connection is under half its learned rate, and the write is priority 1. |
| Bulk apply lag | Shaped by the CRM daily budget | A 100,000-record day is a throughput goal, not a wall-clock promise. |
| Lost committed writes | Zero | A commit means the Postgres transaction that contains the outbox row committed. The chaos test is the gate. |
| Duplicate CRM records per canonical id | Zero user-visible duplicates | Effectively-exactly-once upserts, defined below. |
| RPO, committed transaction | 0 | `synchronous_commit = on`. RDS Multi-AZ replicates synchronously. |
| RPO, region loss | Up to 24 h | Latest automated snapshot. A10. |
| RTO, pod death | 2 min | Image already pulled, a second replica is up, PDB keeps one. |
| RTO, AZ loss | 15 min budget | RDS Multi-AZ failover is usually 1–2 min. The budget covers DNS, pool reconnect, and Amazon MQ leader election. |
| RTO, region loss | 24 h, manual | A10. Not automated. |
| Tenant fairness | A quiet tenant's priority-1 outbox age stays under 120 s while another tenant backfills | Fair relay quantum plus a non-blocking limiter. The chaos suite includes this case. |

Availability is a property of webhook ingest and MCP reads. Sync lag has its own SLO because a healthy engine can still be waiting on a CRM budget.

## System context

```mermaid
flowchart LR
  subgraph clients [Clients]
    agent[AI agent]
    operator[Operator]
  end
  subgraph edge [Edge]
    alb[Application Load Balancer]
  end
  subgraph vendors [CRM APIs]
    hs[HubSpot]
    sf[Salesforce]
    pd[Pipedrive]
  end
  subgraph compute [EKS workloads]
    wh[webhook-ingress]
    api[api]
    mcp[mcp-server]
    relay[outbox-relay]
    worker[worker]
  end
  subgraph stores [State]
    pg[(PostgreSQL)]
    redis[(Redis)]
    mq[[RabbitMQ]]
  end
  agent --> alb
  operator --> alb
  alb --> mcp
  alb --> api
  alb --> wh
  hs --> alb
  pd --> alb
  wh --> pg
  api --> pg
  mcp --> pg
  relay --> pg
  relay --> mq
  mq --> worker
  worker --> redis
  worker --> pg
  worker --> hs
  worker --> sf
  worker --> pd
  sf --> worker
```

HubSpot and Pipedrive push webhooks to `webhook-ingress`. Salesforce Change Data Capture is a stream the worker pulls, so that arrow points at the worker. All three receive upserts from the worker. The admin API serves operators: OAuth callbacks, mappings, backfill, pause, replay, MCP client provisioning. The MCP server is a separate deployment so a surge of agent traffic cannot starve webhook accept.

One container image, `crm-sync-engine`, built from `github.com/Shubhamsk1/crm-sync-engine`. Processes are `api`, `webhook-ingress`, `worker`, `outbox-relay`, `mcp`, `migrate`, and `retention`.

## Components

| Component | Responsibility |
| --- | --- |
| `webhook-ingress` | Verify the provider signature, insert the idempotency key, `inbound_events`, and an outbox row, return 200. No CRM call and no mapping logic. |
| `api` | Operator authentication, OAuth connect and refresh setup, mapping versions, backfill jobs, pause, dead-letter replay, MCP client creation. |
| `mcp-server` | MCP over stdio and streamable HTTP. Scope checks, dry-run confirmations, audit, outbox insert. Reads the canonical store. |
| `outbox-relay` | Single active leader. Deficit round-robin across tenants. Publishes identifier-only messages to RabbitMQ. |
| `worker` | Apply inbound events, batch and upsert outbound records, poll, run Salesforce CDC, penalize the limiter, write dead letters. |
| PostgreSQL | Tenants, connections, credentials, mappings, canonical records, cursors, outbox, idempotency, dead letters, audit, MCP authz state. |
| RabbitMQ | Durable shard queues and TTL delay queues. Disposable relative to Postgres: a lost message is replayed from the outbox. |
| Redis | Token bucket, daily budget mirror, in-flight leases, and the per-connection pause flag. Disposable. A cold bucket restarts at the start fraction. |

Canonical data and credentials never travel on the broker. An AMQP message carries `tenant_id`, `connection_id`, `outbox_id`, `outbox_created_at`, `op`, and `attempt`. `outbox_created_at` keeps the worker's update on one monthly partition. The worker loads field values from Postgres inside the VPC. That keeps contact PII in the database we already encrypt and back up, and it means a republish cannot deliver a stale field map: the worker always reads the latest committed state, then the idempotency key decides whether the CRM call is still needed.

## Data flow

### Inbound, CRM to engine

```mermaid
flowchart TD
  src[Webhook or poll page or CDC event]
  verify[Verify signature or stream auth]
  dedupe[Insert idempotency key]
  save[Insert inbound_events and outbox row]
  http[Return 200 or advance the poll cursor]
  pub[Relay publishes an identifier message]
  apply[Worker merges fields and commits]
  out[Outbox row for the other CRM]
  src --> verify --> dedupe --> save --> http
  save --> pub --> apply --> out
```

The HTTP response is sent after the Postgres commit and before any fan-out. A duplicate delivery hits the unique idempotency key, returns 200, and writes nothing else. Providers retry when they see a non-2xx, which is what we want if the commit failed.

Polling and CDC enter the same `inbound_events` table. They do not have a separate apply path. The poll cursor moves in the same transaction as the page's inserts, so a crash re-reads the page and the idempotency keys drop the duplicates.

### Outbound, engine to CRM

```mermaid
flowchart TD
  row[Pending outbox row]
  fair[Relay takes that tenant share]
  q[Shard queue]
  lim[Acquire Redis tokens and in-flight lease]
  up[Connector BatchUpsert]
  ok[Mark outbox applied and ack]
  delay[Publish to a TTL delay queue and ack]
  dead[Insert dead_letters and ack]
  row --> fair --> q --> lim
  lim -->|tokens granted| up
  lim -->|denied or paused| delay
  up -->|success| ok
  up -->|rate limit or 5xx| delay
  up -->|validation or auth failed| dead
```

The worker does not sleep on a rate limit and does not nack-requeue. Both of those would leave the tenant's message at the head of a shared shard and stall everyone behind it. It publishes to a delay queue, acks the original, and the TTL dead-letters the message back onto the consistent-hash exchange with the original routing key. A daily budget exhaustion is different: the worker sets the outbox row back to `pending` with `available_at` at the provider reset and acks the broker message, so the row waits in Postgres instead of cycling through 10-minute delays all night.

### MCP write

```mermaid
flowchart TD
  tool[update_deal_stage or log_activity]
  authz[Client, tenant, tool, and field allowlist]
  preview[dry_run true: store confirmation, append audit]
  commit[dry_run false: check hash, commit outbox and audit]
  same[Outbound path above]
  tool --> authz
  authz --> preview
  authz --> commit --> same
```

Search never enters this path. `search_contacts` is a read of `records` under the same scope check, and it returns only allowlisted fields. A write omitted `dry_run` is rejected. The confirmation row stores a hash of the canonical arguments and expires after 5 minutes. The commit call has to present the same arguments.

## Delivery guarantees

Three layers, with different meanings. Collapsing them into "exactly once" would be false.

**At-least-once on the wire.** HubSpot and Pipedrive retry webhooks. The poller overlaps its watermark. The relay can publish, crash before it marks `published_at`, and publish again. A worker can call the CRM, crash before `ack`, and receive the message again. An HTTP client can time out after the CRM has committed. None of these steps has a distributed transaction with the others.

**Exactly-once database transition, conditional on a Postgres unique key.** The inbound path inserts `idempotency_keys` in the same transaction as `inbound_events` and the outbox row. A retry conflicts and performs no second write. The apply path flips `inbound_events.applied_at` from null in the same transaction as the canonical write and the outbound outbox row. Two appliers cannot both observe a null and both commit. The MCP confirm consumes `mcp_confirmations` in the same transaction as the field update, the outbox row, and the audit row.

**Effectively-exactly-once CRM side effect.** A repeated call converges to one CRM record. The engine never blind-creates on a retry.

- HubSpot batch upsert uses `idProperty = crm_sync_engine_id`, a unique custom property equal to our `records.id`.
- Salesforce upsert uses the external id field `Crm_Sync_Engine_Id__c`.
- Pipedrive API v2 has no batch upsert and no external-id upsert. The connector searches by the custom field `crm_sync_engine_id` and then PATCHes. If the previous response was lost, the search finds the row the first call created. `record_links.external_id` is written only after a response, and a missing link plus a found search result heals it.

The idempotency key for an outbound upsert is `up:{connection_id}:{object}:{record_id}:{vector_digest}`. A retry of the same decision reuses it. A newer field change has a new vector digest and is a new upsert, which is what we want.

What this does not cover: a CRM workflow that sends mail, or a round-trip that echoes our write back as a new change. Echo suppression is in the low-level design. CRM-side automations are outside the guarantee and are called out as a non-goal so a tenant does not configure a "send email on every write" workflow against a field we touch.

## Rate limits we design against

Figures below are the vendors' published limits, checked against their docs in December 2026. The engine does not hard-code a tenant's plan. It starts from assumption A13 and then follows `Retry-After`, rate-limit headers, and the Salesforce Limits resource. AIMD moves the live rate between a floor and that ceiling. The algorithm is in the low-level design.

| CRM | Burst | Daily | Batch | Subscribe |
| --- | --- | --- | --- | --- |
| HubSpot private app, Free or Starter | 100 requests / 10 s per app | 250,000 requests / account | 100 records, counted as 1 request | HTTPS webhook, signature v3 |
| HubSpot private app, Professional or Enterprise | 190 / 10 s | 625,000 or 1,000,000 | 100 | HTTPS webhook, signature v3 |
| HubSpot public OAuth app | 110 / 10 s per installed account | Shared differently from private apps | 100 | HTTPS webhook, signature v3 |
| Salesforce production REST | 25 concurrent calls that last 20 s or longer | 100,000 + per-license allocation. A13 uses 110,000 for a 10-seat Enterprise org | sObject Collections, 200 records | CDC stream on the worker, else poll |
| Salesforce Bulk API 2.0 | Async jobs | 150,000,000 records / 24 h, 15,000 batches / 24 h, shared with Bulk v1 | Up to 10,000 records per ingest chunk | Used for backfill only |
| Pipedrive | Per token, rolling 2 s window. OAuth: 80 / 160 / 400 / 480 by plan Lite through Ultimate. API tokens are a quarter of that. Search is 10 / 2 s | 30,000 × plan multiplier × seats. Multipliers 1, 2, 5, 7 | No v2 batch upsert. `MaxBatchSize = 1` | HTTPS webhook with the basic-auth secret we set at subscribe time |

HubSpot returns `429` with `policyName` of `SECONDLY` or `DAILY`, and can return `423` while a large upsert is in progress. Their object docs say a `423` should be followed by at least 2 seconds of delay. Pipedrive's `x-ratelimit-reset` is the remainder of the 2-second burst window, not a Unix timestamp. Salesforce daily exhaustion comes back as `REQUEST_LIMIT_EXCEEDED`. The connector maps all of these onto one typed error, `KindRateLimited`, with `RetryAfter` and `DailyExhausted` set explicitly so the worker does not guess from a status code.

Default numeric profile (A13), also the hard ceiling the bucket will not be configured above:

| CRM | max rate | burst capacity | max in flight | batch |
| --- | --- | --- | --- | --- |
| HubSpot | 19 per second | 19 | 8 | 100 |
| Salesforce REST | 10 per second | 10 | 10 | 200 |
| Pipedrive | 80 per second | 80 | 4 | 1 |

The start rate is 30% of max. Additive increase is 5% of max, once per 30 seconds with no 429. A 429 halves the rate, down to a floor of the greater of 0.5 requests per second and 5% of max. A daily exhaustion parks the connection until the provider reset and does not burn the dead-letter attempt counter.

## Failure modes

| Failure | What the engine does | What the tenant sees |
| --- | --- | --- |
| Bad webhook signature | 401, nothing stored | The provider may retry. Reconciliation poll closes a real gap. |
| Duplicate webhook or overlapping poll | Unique key conflict, 200, no second write | Nothing |
| Worker killed after the CRM accepted and before commit | Redelivery runs the same upsert | One CRM record. `applied_at` lands on the retry. |
| Worker killed before the CRM call | Redelivery | Lag only |
| Redis unavailable | Acquire fails closed. No local token grants. | Sync pauses. MCP reads continue. A page fires. On return, a missing key reseeds at the start fraction. |
| RabbitMQ unavailable | Relay leaves rows `pending`. Ingress still commits. | Lag. When the broker returns, the relay drains. Rows stuck in `published` with no outcome for 60 minutes are set back to `pending`. |
| Postgres primary unavailable | Webhook returns 500 so the provider retries. MCP and api fail readiness. | Outage until Multi-AZ failover. Committed rows are intact. |
| Burst 429 or HubSpot 423 | AIMD decrease, delay queue, pause flag so the relay stops adding to the pile | That connection slows down. Other tenants keep their quantum. |
| Daily budget exhausted | `available_at` set to the reset time, status back to `pending` | That connection waits until the provider window resets. No dead letter. |
| 401 after a refresh attempt | Connection status `degraded`, record dead-lettered with reason `auth` | Operator reconnects OAuth. Replay resumes the row. |
| Validation 400 or 422 | Dead letter immediately, attempt counter not relevant | That record waits for a mapping fix and a replay. The rest of the batch is per-record: the connector returns per-item results. |
| One tenant backfills hundreds of thousands of rows | Deficit round-robin caps publishes per tick. The pause flag stops a rate-limited tenant from refilling the shard. | Other tenants' interactive writes stay inside the lag SLO. |
| Stolen MCP bearer token | Scope still applies. Writes still require a fresh confirmation. Audit shows the client id. | Disable the client. The database stores a hash of the token. |
| Handler forgets the tenant predicate | `crm_mcp` and `crm_api` are under row-level security and see zero rows | The call fails closed. |
| Region loss | Restore the latest snapshot into a new stack | Data newer than the last snapshot is gone. RPO up to 24 h. |

## Scaling

Scale-out follows the bottleneck, which is per-connection CRM budget.

- Workers scale with KEDA on the sum of ready messages across `crm.sync.shard.*`. Minimum 2, maximum 16. Past the point where every active connection is limited, more workers only add Redis and Postgres chatter.
- The relay is a single active leader behind a Postgres advisory lock, with a second replica for failover. One leader publishing the design quantum is enough for the year-1 rate and for a single-connection backfill at the HubSpot ceiling. A second leader would double-spend deficit counters.
- `webhook-ingress`, `api`, and `mcp-server` scale on CPU. Minimum 2, maximum 6.
- Postgres scales vertically first, from `db.r6g.large` upward. A read replica is not in the MVP. Search reads the primary, which A7 keeps cheap, and it avoids a replica lag window right after a confirm.
- Redis holds a few hundred small hashes. It scales vertically. The limiter always talks to the primary endpoint.
- RabbitMQ starts at 32 shards. Add shards only when a shard stays deep while the limiter is not pausing the tenants on it. Consistent-hash moves some tenants when the set changes. Idempotent upserts make that move safe. In-flight delay messages carry the tenant routing key and land on whatever shard the new map assigns.

The 200-tenant design target does not imply 200-tenant hardware on day one. It means we do not pick a mechanism, such as one queue per tenant per object, that we would have to throw away at that point.

## Security model

Tenants share a database and a broker. Isolation is in the data model and the database roles, not in separate clusters.

- Every tenant-owned row carries `tenant_id`. `crm_mcp` and `crm_api` have row-level security forced. They only see rows matching `app.tenant_id`, which the handler sets with `SET LOCAL` after authentication. `crm_worker`, `crm_relay`, `crm_webhook`, and `crm_retention` bypass RLS because they legitimately scan across tenants. The cross-tenant statements are listed in the database design, and an integration test greps for anything else.
- OAuth access and refresh tokens use envelope encryption. A KMS CMK wraps a per-row data key. AES-256-GCM encrypts the token. Workers decrypt in memory, cache until a minute before expiry, and never place the plaintext in the outbox, the broker, a trace, or a tool result. Refresh uses a Postgres advisory lock per connection so two workers cannot rotate the same Salesforce refresh token.
- Webhook routes are unauthenticated at the edge and authenticated by signature. HubSpot uses signature v3 and a 5-minute timestamp skew. Pipedrive uses the basic-auth password we generated at subscribe time, compared in constant time. The connection id in the URL is a UUID, which is not a secret. Salesforce has no anonymous webhook route.
- MCP HTTP uses a bearer token. We store only its SHA-256 hash. The client is bound to one tenant. stdio is for local development: the same authz code reads `CRM_SYNC_MCP_TOKEN`. Stdio is not deployed in the cluster.
- Write tools require a field allowlist. A field outside the list rejects the whole call. There is no partial write.
- `audit_log` is append-only by grant and by trigger.
- Logs go through a scrubber that drops `Authorization`, token JSON, and the credential columns.
- Network: the load balancer is the only public ingress. RDS, ElastiCache, and Amazon MQ sit in private subnets. Metrics are scraped inside the cluster, not published on the load balancer.

Admin API authentication is a single operator in year 1, stored as a hashed token in `operators`. That is a deliberate MVP limit. MCP clients are the tenant-scoped principals. A stolen operator token is full access, so it lives in Secrets Manager, is long and random, and every admin call is audited with `actor_type = operator`.

## Capacity

Year-1 volumes, from A1–A5, A11, A12, and A15.

| Item | Derivation | Year-1 figure |
| --- | --- | --- |
| Inbound mutations | 25 tenants × 20,000 / day | 500,000 / day, about 6 / s average |
| Peak overlap | 10 × 100,000 / 86,400 | about 12 / s |
| Stored records | 25 × 200,000 | 5,000,000 rows, about 20 GB at 4 KB |
| Record links | 2 connections | 10,000,000 rows |
| Field state | 8 fields | 40,000,000 rows, about 10 GB at 250 bytes |
| Inbound payload retention | 14 days × 500,000 × 2 KB | about 14 GB |
| Outbox retention | 14 days, identifier payload about 1 KB | about 7 GB |
| Broker | identifier messages, low hundreds per second even during one backfill | far under an `mq.m5.large` cluster |
| Redis | one hash, one daily hash, one zset per connection | under 10 MB at 200 tenants |
| MCP | A7 | 20 requests / s peak |

Disk for year 1, including indexes at roughly 1× the heap, fits in 200 GB with room. gp3 storage autoscaling is capped at 1 TB so the 200-tenant book (40,000,000 records × 4 KB is 160 GB of heap before indexes) has a place to grow without a new design. The small-deployment cost in the infrastructure doc uses the 200 GB starting allocation, not the 1 TB cap.

A HubSpot backfill of 200,000 records at the starting rate (30% of 19 rps, batch 100) is about 570 records per second and finishes in a few minutes, provided the daily pool has 2,000 requests. The limiter, not the database, decides that duration. Salesforce backfill goes through Bulk API 2.0 so it does not spend the daily REST allocation 200 records at a time.

## The 5× story, the chaos bar, and the mapping eval

These are acceptance targets for later harnesses. Nothing here is a measured result.

**Benchmark.** On a CRM that meters requests and accepts batches of at least 20, records per second with the batcher on must be at least 5× the single-record configuration, at the same learned request rate, against the fake CRM. The fake is configured with that CRM's published limit. The factor is 5 rather than the theoretical batch size because a 200 ms flush does not always fill a batch, and because HubSpot will return `423` if we stream huge upserts with no gap. Pipedrive's batch size is 1, so its gain comes only from coalescing several edits of one record into one PATCH. The 5× bar does not apply to Pipedrive. The harness reports the three CRMs separately.

**Chaos.** Kill a worker after the fake CRM has recorded the upsert and before ack: one CRM record per correlation id, one applied outbox row. Inject 429s: the rate gauge drops, no rate-limit row is dead-lettered, every outbox row eventually applies, no duplicate correlation id. Inject 500s: retries then success or a dead letter, and a replay completes. Run a backfill for tenant A beside an interactive write for tenant B: B's priority-1 age stays under 120 seconds.

**Mapping suggester.** A `Suggester` interface proposes a mapping document. It cannot set `field_mappings` active. An eval set of gold field pairs scores precision, recall, and owner accuracy. The suggestion is shown to an operator only after precision on the held-out set is at least 0.9. The default build has no suggester wired in.

The interfaces, the fault-injection hooks, and the eval layout are in the low-level design. The hooks refuse to start when `CRM_SYNC_ENV=prod`.

## Trade-offs

The long form is the ADR set. The short form:

- Postgres transactional outbox, not Debezium. The outbox row commits with the business write, and the broker stays disposable. We accept a relay to operate and we avoid a second pipeline that can lag or drop.
- RabbitMQ with a consistent-hash exchange and a fair relay, not Kafka and not one queue per tenant. Our ordering unit is the record, enforced with idempotency, not a partition log. Thirty-two queues stay stable at 200 tenants. Fairness is applied at publish time, where the relay can see every tenant's backlog.
- Redis for the bucket, shared by every worker, fail-closed when Redis is down. An in-process bucket would let N replicas multiply the tenant's rate by N.
- Per-field version vectors, with source-of-truth as a per-field policy. A single `updated_at` loses concurrent edits and cannot express "email is owned by HubSpot, stage is owned by Salesforce."
- MCP on the official Go SDK, stdio for local use and streamable HTTP in the cluster, with confirm-before-write and tokens that never leave the worker.

Amazon MQ for RabbitMQ is the broker in AWS because the consistent-hash plugin is on its supported list, the delay path uses TTL and a dead-letter exchange (the delayed-message plugin is not available there, and we do not need it), and a 3-node `mq.m5.large` cluster is the smallest production-shaped broker that survives an AZ event. The infrastructure doc has the cost and the single-node alternative.

## Document map

- [Low-level design](02-lld.md) — packages, contracts, algorithms, sequences.
- [Database design](03-database-design.md) — schema, indexes, retention, Redis keys.
- [Infrastructure design](04-infra-design.md) — runtime, delivery, observability, cost, recovery.
- [ADR 0001](adr/0001-postgres-transactional-outbox.md) — outbox versus change data capture.
- [ADR 0002](adr/0002-rabbitmq-consistent-hash-and-fair-relay.md) — broker and partitioning.
- [ADR 0003](adr/0003-redis-adaptive-rate-limiter.md) — shared limiter.
- [ADR 0004](adr/0004-per-field-conflict-resolution.md) — conflicts.
- [ADR 0005](adr/0005-mcp-transport-and-write-safety.md) — MCP.
