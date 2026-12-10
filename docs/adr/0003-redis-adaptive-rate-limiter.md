# ADR 0003: Redis adaptive rate limiter

- Status: accepted
- Date: 2026-12-10

## Context

Every worker replica calls the same CRM connection, and the CRM counts them as one tenant. An in-process token bucket on each replica multiplies the allowed rate by the replica count. KEDA can run 16 workers. Sixteen times even a conservative bucket will trip a 429 storm and, on HubSpot and Pipedrive, can spend a daily budget that does not reset until midnight.

The published limits differ by vendor, by plan, and by the hour. HubSpot meters a 10-second window and a daily pool. Salesforce meters a daily allocation and a concurrency cap on long calls. Pipedrive meters a token budget and a 2-second burst, and its reset header is a duration, not a timestamp. A static sleep between calls ignores all of that, and it stalls every tenant sharing the worker.

## Decision

The bucket lives in Redis, one hash per connection, mutated only by a Lua script so concurrent workers cannot overspend. The rate moves with AIMD. It starts at 30% of the published ceiling, adds 5% of the ceiling after each clean 30 seconds, and halves on a 429, down to a floor. `Retry-After` is honored by a cooldown in the same hash. A daily exhaustion is not AIMD: the outbox row is parked until the provider reset, and the attempt counter is not incremented.

A sorted set per connection caps in-flight calls, with a 60-second lease so a dead worker's slot returns. A pause key tells the relay to stop publishing that connection while the cooldown lasts.

When Redis is down, acquire fails closed. Workers do not fall open to a process-local bucket.

## Consequences

- Scaling workers does not scale one tenant's request rate.
- A 429 from one connection slows that connection. Other connections keep their own buckets and their own relay quantum.
- Redis is disposable. A missing key reseeds at the start fraction, which is the safe direction. The limiter reads and writes the primary only.
- A Redis outage pauses sync and pages. MCP reads keep working, because they do not consult the bucket. The alternative, a degraded local bucket at `min_rate / N`, needs a reliable N. KEDA's replica count is a poor N, and an underestimate overshoots the CRM. A pause is cheaper than a ban.
- Floats are stored as strings. Redis coerces Lua numbers to integers, and a rate of 5.7 truncated to 5 would be a real bug. The script formats `%.6f`.

## Alternatives

An in-process bucket was rejected for the multiplication problem above. It is the right tool for a single-process demo and the wrong tool the moment HPA adds a pod.

A Postgres row updated with `UPDATE ... RETURNING` can implement a bucket and would keep one less datastore. Every CRM call would take a row lock and a commit on the same primary that holds the outbox. At a backfill of several hundred requests per second against one connection, that lock is a hotspot next to the outbox claim. Redis exists so the hot key stays off the primary. The daily budget mirror is small enough that Postgres could hold it. Splitting the limiter across two stores is a worse design than putting all of it in Redis.

A third-party API gateway in front of the CRMs was rejected because the limit is per tenant per CRM, the adaptation depends on provider-specific headers, and the gateway would not know about our outbox pause flag.
