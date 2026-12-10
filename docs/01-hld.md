# High-level design

crm-sync-engine synchronizes contacts and deals between HubSpot and Salesforce, and exposes an MCP server so an agent can read and write that data under a scope. PostgreSQL is the system of record and the work queue. Redis holds the shared rate-limit buckets. Pipedrive, then activities, come after that pair works. This document is the architecture. The low-level design, the database design, and the infrastructure design are linked at the end.

The binding constraint is the CRM's published rate limit, not our CPU and not a message broker. A tenant at the top of the target range changes 100,000 records in a day, about 1.2 records per second. A HubSpot public OAuth app is allowed 110 requests per 10 seconds, and a batch of 100 records is one request. The engine turns a durable, fair, idempotent set of changes into CRM calls that stay inside those limits, including when one tenant is backfilling and another needs a single write.

## Problem

Teams that sell through more than one CRM end up with two copies of a contact and a deal stage that moved in one system only. An agent cannot safely touch either system when the only credential on offer is a raw OAuth token. Point-to-point scripts double-create a record when a request times out, or they let one tenant's backlog occupy every worker.

## Goals

- Sync contacts and deals both ways between HubSpot and Salesforce, per tenant.
- Survive worker crashes and 429/500 responses with no lost committed write, and with one CRM record per canonical id for those two CRMs.
- Keep one tenant's backlog from taking another tenant's claim share.
- Let an MCP client search contacts and submit writes that are scoped, approved by a person when the client requires it, and audited. The client never receives a CRM token.
- Leave seams for a throughput benchmark, a chaos test, and a later mapping suggester.

## Non-goals

- Pipedrive and activities in the first milestone. The connector order is HubSpot and Salesforce contacts and deals, then Pipedrive, then activities.
- Salesforce Change Data Capture and Bulk API 2.0. The MVP polls REST.
- Propagating deletes or CRM-side merges to the other system. A deletion is tombstoned locally and is not recreated.
- A workflow builder, an expression language, or a customer-facing UI.
- Live read-through from MCP search to the CRM. Search reads the canonical store.
- Exactly-once execution of automations inside the CRM.
- A message broker. Workers claim queue rows from Postgres.
- Kubernetes as the MVP runtime. The scale-out path is a section of the infrastructure design, not the system we deploy.
- Multi-region replication. Region loss is data loss.
- Version vectors. The CRMs do not send causal context.
- Field-level encryption of contact PII. Envelope encryption is for OAuth tokens. The volume is encrypted.

## Assumption set A

Every number uses one of these assumptions or a vendor's published limit. Open questions are listed at the end and are not filled in with guesses.

| Id | Assumption |
| --- | --- |
| A1 | Year-1 production is 25 active tenants. The schema and the claim query are shaped so 200 tenants do not force a rewrite. |
| A2 | Steady state is 20,000 record mutations per tenant per day. A peak day, including backfill, is 100,000. A mutation is one canonical record changing. |
| A3 | The stored book per tenant is 200,000 records. Year 1 is 5,000,000 rows. |
| A4 | The MVP pair is one HubSpot portal and one Salesforce org per tenant. A second connection of the same provider is rejected. |
| A5 | At most 10 tenants run at the peak rate together. Aggregate ingest is then about 12 mutations per second. |
| A6 | A new tenant may list 200,000 records once per CRM. HubSpot list paging uses the general request budget, not the CRM Search API. |
| A7 | MCP traffic peaks at 20 tool calls per second across all tenants, payloads under 32 KB, page size at most 50. |
| A8 | Webhook bodies over 256 KB are rejected. The p99 body is under 64 KB. The worker fetches the record by id. |
| A9 | A cost month is 730 hours. The region is us-east-1. |
| A10 | One region, one VM. Region loss is data loss. A nightly dump to S3 covers disk loss only. |
| A11 | An MVP mapping carries 8 fields per object, including at most 2 reference fields on a deal. |
| A12 | `audit_log` records MCP calls, denials, approvals, mapping changes, merge decisions, dead letters, and connection lifecycle. It does not record one row per successful bulk apply. Under 100,000 rows per day. |
| A13 | Until response headers or the Salesforce Limits resource override them, HubSpot uses the public-app ceiling of 11 requests per second and Salesforce uses 10 requests per second. Pipedrive is not on the MVP path. Its ceiling, when the connector lands, starts at 40 requests per second (Lite OAuth, 80 requests per 2 seconds, per token). |
| A14 | The Salesforce planning daily budget is 110,000 calls, the Enterprise formula for a 10-seat org (`100,000 + 10 × 1,000`) until `/limits` returns the live number. |
| A15 | Average canonical JSON is 4 KB. |

## Requirements

### Functional

1. A tenant connects HubSpot and Salesforce with OAuth. Tokens are envelope-encrypted and are never returned to an MCP client or written to a log.
2. Inbound sync polls. A webhook is a hint to fetch that record now. It is not the source of truth.
3. Before the first push, a match pass links pre-existing contacts by normalised email and leaves pre-existing deals unpushed until an operator confirms the match.
4. Outbound state is one dirty row per connection and record. The worker pushes the latest canonical state.
5. Each mapped field uses a three-way merge against the last synced value, or a source-of-truth owner.
6. A failed record lands in `dead_letters` and can be replayed. Replay re-dirties the row from current state.
7. The OAuth callback can provision the correlation field in the CRM and will not push until that field is ready.
8. MCP exposes `search_contacts`, `update_deal_stage`, and `log_activity`. `log_activity` ships with activities, not with the first milestone. The contract is specified now.
9. A write preview is not authorization. When the client requires human approval, an operator approves the confirmation before the commit call is accepted.
10. Every allow, denial, preview, approval, and commit appends to `audit_log`.

### Non-functional

| Quality | Target | Bound |
| --- | --- | --- |
| Webhook hint latency | p99 under 200 ms | One primary commit. No CRM call on this path. Body ≤ 256 KB (A8). |
| MCP search latency | p95 under 300 ms | Canonical store, ≤ 50 rows, prefix of at least 2 characters (A7). |
| MCP commit latency | p95 under 400 ms | Measured after the confirmation is approved. The human wait is outside this number. |
| Interactive apply lag | p95 under 120 s from commit to CRM acceptance | The process is up, and the connection is under half its learned rate. |
| Bulk apply | Shaped by the CRM budget | A 100,000-record day is a throughput goal. The capacity section has the arithmetic. |
| Lost committed writes | Zero | A commit means the transaction that wrote the dirty row committed. |
| Duplicate CRM records per canonical id | Zero on HubSpot and Salesforce | Correlation-id upsert. Pipedrive, when it arrives, is best-effort with detection. |
| Tenant fairness | A quiet tenant's priority-1 dirty row is claimed within 120 s during another tenant's backfill | The claim query caps rows per tenant per batch. |
| RPO, process crash | 0 | `synchronous_commit = on`. |
| RPO, VM disk loss | Up to 24 h | Nightly `pg_dump` to S3 (A10). |
| RPO, region loss | Data loss | Reconnect and re-backfill (A10). |
| RTO, process crash | 2 min | Compose or systemd restarts the process. |
| RTO, disk loss | 4 h | Restore the dump onto a new VM. This is an operator runbook, not an automatic failover. |

The MVP is one VM. It does not target 99.9% availability. Providers retry webhooks, and the next poll closes a gap after a restart.

## System context

```mermaid
flowchart LR
  subgraph clients [Clients]
    agent[AI agent]
    operator[Operator]
  end
  subgraph edge [Edge]
    http[HTTP port]
  end
  subgraph vendors [CRM APIs]
    hs[HubSpot]
    sf[Salesforce]
  end
  subgraph compute [Processes]
    wh[webhook-ingress]
    api[api]
    mcp[mcp-server]
    worker[worker]
  end
  subgraph stores [State]
    pg[(PostgreSQL)]
    redis[(Redis)]
  end
  agent --> http
  operator --> http
  http --> mcp
  http --> api
  http --> wh
  hs --> http
  wh --> pg
  api --> pg
  mcp --> pg
  worker --> pg
  worker --> redis
  worker --> hs
  worker --> sf
```

Pipedrive is the same shape when that connector is added. It is not in the MVP diagram because it is not in the MVP deploy.

One image, `crm-sync-engine`, module `github.com/Shubhamsk1/crm-sync-engine`. Processes are `api`, `webhook-ingress`, `worker`, `mcp`, `migrate`, and `retention`. There is no relay process and no broker.

## Components

| Component | Responsibility |
| --- | --- |
| `webhook-ingress` | Resolve the connection, dedupe the delivery, store a fetch hint, return 200. No CRM call. |
| `api` | Operator auth, OAuth, schema provisioning, mappings, match confirmation, backfill, replay, MCP clients, approval of write previews. |
| `mcp-server` | Streamable HTTP and local stdio. Scope checks, previews, approval enforcement, quotas, audit. Reads Postgres. |
| `worker` | Poll, fetch hints, merge, claim dirty rows fairly, call the CRM, complete or reschedule the row. |
| PostgreSQL | Tenants, connections, credentials, mappings, canonical records, the dirty set, idempotency, dead letters, audit, MCP authz. |
| Redis | Rate-limit buckets only. Disposable. A missing key reseeds at the start fraction. |

A queue row stores ids, a state version, and schedule fields. It does not store contact fields. The worker reads the canonical row at claim time and pushes that. A stale in-memory copy cannot exist, because nothing is copied onto a bus.

## Data flow

### Inbound

```mermaid
flowchart TD
  poll[Poll page or webhook hint]
  fetch[Fetch the record through the limiter]
  merge[Three-way merge per field]
  save[Commit canonical state and dirty rows]
  poll --> fetch --> merge --> save
```

The poll is the source of truth. A webhook inserts one `outbox` row with `op = fetch` and returns 200 after that commit. The worker then performs the same fetch and merge as a poll of one record. Duplicate deliveries hit `idempotency_keys` and write nothing else.

### Outbound

```mermaid
flowchart TD
  lim[Acquire Redis tokens for N calls]
  claim[Claim N times MaxBatchSize rows]
  up[Upsert by correlation id]
  done[Fenced delete if the read version is unchanged]
  park[Reschedule the owned lease]
  dead[Insert dead_letters]
  wait[Set next_claim_at and do not touch outbox]
  lim -->|granted| claim --> up
  lim -->|denied or Redis down| wait
  up -->|success and version matches| done
  up -->|version moved| park
  up -->|retryable| park
  up -->|permanent| dead
```

HubSpot batch upsert uses `idProperty = crm_sync_engine_id`. Salesforce sObject Collections upsert uses `Crm_Sync_Engine_Id__c` with `allOrNone = false`. A whole-batch HubSpot rejection is bisected down to the bad record. Whether HubSpot rejects the whole batch for one bad row is an open question; the bisect is correct either way.

The worker acquires tokens before it claims. A denial does not lease rows. Completion is fenced by the worker id and the claim timestamp, and it deletes the row only when the version it read is still current. The HTTP deadline sits inside the lease. That is the serialization: one dirty row, one owner, and a late response cannot finish a lease it no longer holds.

### MCP write

```mermaid
flowchart TD
  preview[dry_run preview]
  hold[Confirmation stored against state_version]
  human[Operator approves]
  commit[Commit call checks version and quota]
  same[Outbound path]
  preview --> hold --> human --> commit --> same
```

Search never enters this path. A client with `requires_human_approval` (the default) cannot consume its own confirmation. The approval is `POST /v1/approvals/{id}`. Dry-run is a preview.

## Delivery guarantees

**At-least-once on the wire.** Polls overlap their watermark. Providers retry webhooks. A worker can crash after the CRM accepts a call and before it deletes the dirty row. The next claim sends the same latest state.

**Exactly-once database transition where a unique key exists.** Webhook ingest inserts `idempotency_keys` in the same transaction as the fetch hint. There is no second event table. The dirty row is unique on `(connection_id, record_id, op)` for a push, and on `(connection_id, object_type, external_id, op)` for a fetch hint. A poll page commits each record in its own savepoint, so one bad record becomes a dead letter and the cursor still moves.

**Effectively-exactly-once on HubSpot and Salesforce.** We upsert by the correlation id we provisioned. A repeated call converges to one CRM record. We do not send an idempotency key to the CRM. None of these APIs accept one. The dedupe is the single dirty row plus that correlation field.

**Pipedrive, when that connector is built, is best-effort with detection.** Search-then-create races, and the search index can lag a write (open question). The connector inserts a create-intent row before POST and does not POST again until a delayed search shows the correlation id is absent. A nightly check reports duplicate correlation ids. The product claim for Pipedrive is not "zero duplicates."

CRM-side automations that send mail are outside the guarantee.

## Rate limits

Figures checked against vendor docs in December 2026, except the open questions below. The live rate follows headers and the Salesforce Limits resource. The ceiling below is the hard maximum the bucket will not be configured above. AIMD moves between a floor and that ceiling. Every connector HTTP call goes through `Acquire`, including poll, fetch, search, schema provisioning, token refresh, and the Limits read. Search endpoints use a separate bucket.

| CRM | What we use in the MVP | Ceiling we configure | Separate bucket |
| --- | --- | --- | --- |
| HubSpot public OAuth app | 110 requests / 10 s per installed account. Batch upsert of 100 counts as 1. | 11 requests/s, capacity 11 | CRM Search API, 5 requests/s, 10,000 results per query. Backfill does not use it. |
| Salesforce REST | Collections of 200 with `allOrNone=false`. Daily allocation from `/limits`. Planning value A14. | 10 requests/s, capacity 10, in-flight 10 | None in the MVP. Query is on the main bucket. |
| Pipedrive, later | Per token, per 2 s. Lite OAuth is 80 per 2 s. Daily budget is endpoint token cost, not request count. | 40 requests/s until the plan is known. Per connection, because the token is per user. | Search, 10 requests per 2 s. Cost is a token weight, not 1. |

Private-app HubSpot limits (100 or 190 per 10 seconds, and the daily pools of 250,000 and up) apply to private apps. This product connects with OAuth, so those numbers are not the ceiling.

The start rate is 30% of the ceiling. Additive increase is 5% of the ceiling, at most once per 30 seconds with no applied decrease. A 429 halves the rate at most once per provider window. Further 429s for requests that were issued before that decrease are ignored. The floor is the greater of 0.5 requests per second and 5% of the ceiling. A daily exhaustion sets `available_at` to the provider reset and does not dead-letter the row.

Redis is consulted only by connector HTTP. Webhook accept, the merge of a payload we already have, and MCP search do not touch Redis. MCP quotas live in Postgres. If Redis is down, the worker does not claim. It waits 30 s and tries Acquire again. Inbound merge of an already fetched payload continues. That is the blast radius: all outbound pauses together, and no outbox row is rewritten just because Redis is down.

## Failure modes

| Failure | What the engine does | What the tenant sees |
| --- | --- | --- |
| Bad webhook signature | 401, nothing stored | The next poll fetches the change. |
| Duplicate webhook | Unique key conflict, 200 | Nothing |
| Worker killed after the CRM accepted and before the row was cleared | Lease expires, another claim pushes the latest state | One CRM record on HubSpot or Salesforce |
| Two edits of one record | One dirty row, one claim | The latest canonical state is what gets pushed |
| Redis unavailable | No claim. `next_claim_at` moves 30 s out. | Outbound pauses for every tenant. MCP search and webhook accept keep working. |
| Postgres unavailable | Webhook returns 500 so the provider retries. | Outage until the process can write again. |
| Burst 429 | One AIMD decrease per window, row parked at `Retry-After` | That connection slows. Other connections keep their buckets and their claim share. |
| Daily budget exhausted | `available_at` at the reset time | That connection waits. No dead letter. |
| 401 after one refresh | Connection `degraded`, row dead-lettered as `auth` | Operator reconnects OAuth. |
| Validation error | Dead letter, including a field name when one field is the cause | Replay after the mapping is fixed. |
| One tenant backfills | The cycle grants that tenant at most 2 call slots, then serves the next tenant | Other tenants' priority-1 rows stay inside the lag target. |
| Stolen MCP token | Scope, quota, and human approval still apply | Disable the client. Only the token hash is stored. |
| Forgotten tenant predicate on the MCP role | RLS returns zero rows | The call fails closed. |
| VM disk loss | Restore the latest S3 dump | Up to 24 h of writes are gone. |
| Region loss | No replica | Data loss. Reconnect and re-backfill. |

## Scaling

At A5 the primary handles on the order of tens of transactions per second. The claim query is a lateral read of the pending index, not a broker.

Workers scale by running more than one process against the same database. Each claim locks the connection row, increments `inflight_batches`, and takes `SKIP LOCKED` rows for that many batches. A cycle gives each ready tenant at most 2 call slots before the next tenant. Ready connections are those whose `next_claim_at` has passed. The worker does not scan every pending outbox row to discover tenants. The rotation cursor lives in memory. Losing it on restart is harmless.

The scale-out path, when a single VM is no longer enough, is in the infrastructure design: managed Postgres, managed Redis, and more worker tasks. A broker becomes worth considering only when one primary cannot sustain the claim rate, which is orders of magnitude above this target. The ADR on the work queue states that threshold.

## Security

- MCP sessions set `app.tenant_id` from the client row. `crm_mcp` has row-level security on tenant tables, including connections, credentials, cursors, jobs, and idempotency keys. A missing setting yields zero rows. `crm_api` is the operator role and is not a tenant-isolation boundary.
- `crm_worker` and `crm_webhook` bypass RLS. The webhook bypass exists for one lookup: resolve HubSpot `portalId` or the Salesforce org id to a connection. The worker bypass exists for the cross-tenant claim. Both are listed in the database design.
- OAuth tokens use a KMS data key and AES-256-GCM. Refresh takes a Postgres advisory lock per connection.
- HubSpot webhooks are one app-level URL. Signature v3, 5-minute skew. The connection is resolved from `portalId`, which is unique across tenants. Pipedrive, later, uses the basic-auth secret stored at subscribe time.
- MCP bearer tokens are stored as SHA-256 hashes, with `expires_at` and `last_used_at`.
- `audit_log` rejects UPDATE, DELETE, and TRUNCATE for application roles. A table owner can still disable the trigger. The log is append-only to application roles. It is not tamper-proof.
- Logs pass through a scrubber that drops `Authorization` and credential columns.

## Capacity

Year 1, from A1, A2, A3, A11, and A15.

| Item | Derivation | Figure |
| --- | --- | --- |
| Steady ingest | 25 × 20,000 / day | 500,000 / day, about 6 / s |
| Peak overlap | 10 × 100,000 / 86,400 | about 12 / s |
| Stored records | 25 × 200,000 | 5,000,000 rows, about 20 GB at 4 KB |
| Field state | 8 fields | 40,000,000 rows, about 10 GB |
| Dirty rows | One per connection per changed record, deleted on success | The backlog is the unsent set, not a history |
| Redis | A handful of keys per connection | Under 10 MB at 200 tenants |

HubSpot backfill of 200,000 records, list paging, 100 per request, start rate 3.3 requests/s: 2,000 requests, about 10 minutes. The same arithmetic at the 11 requests/s ceiling is about 3 minutes, and only if every batch is full. The CRM Search API is not on this path, so its 5 requests/s cap and its 10,000-result cap do not bound the backfill. Matching joins the two sides in Postgres on normalised email.

Salesforce backfill reads use SOQL pages (2,000 rows is the usual page). 200,000 rows is 100 queries. Writes use Collections of 200, so 1,000 calls. At 3 requests/s that is about 6 minutes, against a planning daily pool of 110,000 (A14).

## Benchmark, chaos, and the mapping eval

These are acceptance targets for later harnesses. Nothing here is a measured result.

**Benchmark.** On a fake CRM that meters requests and accepts batches of at least 20, records per second with batching must be at least 5× the single-record configuration at the same learned request rate. The factor is 5 rather than the theoretical batch size because batches are not always full. Pipedrive's batch size is 1, so the bar does not apply to it. The read path and the write path are reported separately.

**Chaos.** Kill a worker after the fake CRM has recorded the upsert and before the dirty row is cleared: one CRM record per correlation id, and the row completes on the next claim. Inject 429s: the rate halves at most once per window, no rate-limit dead letter, every dirty row eventually completes. Run a backfill for tenant A beside a priority-1 row for tenant B: B is claimed within 120 seconds.

**Mapping suggester.** A `Suggester` may propose an inactive mapping. It cannot activate one. Held-out precision of at least 0.9 is required before the suggestion is shown to an operator. The default build has no suggester.

Fault injection refuses to start when `CRM_SYNC_ENV=prod`.

## Trade-offs

The ADRs hold the reasoning. In short:

- The dirty row commits with the canonical change. There is no second log.
- Workers claim that row from Postgres. Fairness is a predicate on the claim, which is where a shared broker queue failed for this owner before: one tenant filled the buffer and everyone else waited.
- Redis runs AIMD for the CRM budget, with decrease limited to once per window, and it is allowed to pause every tenant's outbound calls together.
- Conflicts are a three-way merge against the last synced field value. Source-of-truth is available per field.
- MCP previews do not authorize the write. A person approves, and the approval is bound to the record version.

## Open questions

These are unresolved on purpose. Implementation must not invent an answer silently.

1. **Pipedrive search lag.** How long after a successful POST the search index is guaranteed to return the new row is STILL UNVERIFIED. The create-intent path waits and retries the search. The wait needs a measured bound before that connector is called done.
2. **HubSpot batch rejection shape.** Whether one invalid row rejects the entire batch upsert call is STILL UNVERIFIED. The worker bisects on a whole-batch 400 either way.
3. **Pipedrive change attribution.** The webhook field names for the acting user and the change source are STILL UNVERIFIED. Needed only for the Pipedrive milestone, for echo suppression.
4. **Activity external ids.** Whether HubSpot engagements, Salesforce Task or Event, and Pipedrive activities accept a unique custom id suitable for upsert is STILL UNVERIFIED. Activities are not in the MVP.
5. **Public-app HubSpot daily pool.** The burst limit of 110 per 10 seconds is the published OAuth figure. A single daily integer for public apps is STILL UNVERIFIED. The worker treats a `DAILY` 429 as exhaustion and parks until the reset the response describes.
6. **HubSpot list filters.** The design assumes the object list endpoint has no modified-since filter, so incremental poll uses CRM Search with a 10,000-result cap and time-window splits. That assumption is STILL UNVERIFIED against a live portal.
7. **MCP SDK protocol.** Which revision of the protocol `github.com/modelcontextprotocol/go-sdk` speaks, including a stateless streamable HTTP mode, is STILL UNVERIFIED. The MCP milestone pins the module after checking it.

## Document map

- [Low-level design](02-lld.md)
- [Database design](03-database-design.md)
- [Infrastructure design](04-infra-design.md)
- [ADR 0001](adr/0001-postgres-transactional-outbox.md) — the dirty row commits with the change.
- [ADR 0002](adr/0002-postgres-work-queue.md) — Postgres as the queue.
- [ADR 0003](adr/0003-redis-adaptive-rate-limiter.md) — AIMD, and what Redis is allowed to stop.
- [ADR 0004](adr/0004-three-way-field-merge.md) — conflicts.
- [ADR 0005](adr/0005-mcp-transport-and-write-safety.md) — MCP.
