# ADR 0002: Postgres is the work queue

- Status: accepted
- Date: 2026-12-10

## Context

Something has to hand work to workers, cap how much of a backfill sits in front of a quiet tenant, and retry without creating a second copy of the same push.

A shared broker queue hands out work in the order it was published. A tenant in backfill fills that buffer, and everyone else waits behind messages that are already queued. A publisher that runs faster than the CRM drains makes more copies of the same push. Fairness has to be decided when the worker takes the work, where the pending set is still visible.

Kafka and NATS have the same shape at this size. They are a second queue in front of a queue we already have to write, because the push decision must commit with the canonical change.

The target rate is about 6 mutations per second steady, about 12 at a peak overlap (assumptions A2 and A5). A backfill is capped by the CRM, at tens of requests per second, not by the database.

## Decision

The worker acquires rate-limit tokens first and claims second. A denial does not update `outbox`. A grant of `k` calls locks the connection row, increments `inflight_batches` by `k`, and claims `k` times `MaxBatchSize` rows with `FOR UPDATE SKIP LOCKED`. A cycle gives each ready tenant at most 2 call slots. Ready connections are read from `next_claim_at`, not from a scan of every pending row. Completion and reschedule match `claimed_by` and `claimed_at`. Backoff is `available_at` on a row this worker still owns. A dead row is not moved back to pending by a later merge.

A broker is the right next step when one Postgres primary cannot sustain the claim-and-complete rate. That is a few thousand claims per second sustained, or a set of consumer codebases that must not share the primary. Neither is this system. If a broker is introduced later, it should carry the same per-tenant claim cap. A single shared queue repeats the starvation lesson.

## Consequences

- No RabbitMQ in Compose, in Terraform, or on the cost line.
- No delay queues, no sweeper that republishes a copy, no shard map, no relay process.
- A worker crash releases the row when `lease_until` passes. The next claim sends the latest state.
- Fairness is visible in one query plan. It does not depend on how messages happened to be published.
- The primary does more small updates. At the rates above that is the cheap part.

## Alternatives

RabbitMQ with a consistent-hash exchange and a fair relay was the previous draft. It still let a tenant's messages occupy a shard, and the relay's publish rate was unrelated to the CRM's drain rate. Claiming after the token is granted is the same rule, applied to Postgres: do not take work the limiter will not send.

Kafka and NATS were rejected as a second log with a second retention story. Postgres retention is a delete of sent dirty rows, which are not a history.

One queue per tenant on a broker has the same fairness property as the SQL claim and the same operational cost as any broker. It is a later option if the primary becomes the bottleneck described above.
