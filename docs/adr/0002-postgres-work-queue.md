# ADR 0002: Postgres is the work queue

- Status: accepted
- Date: 2026-12-10

## Context

Something has to hand work to workers, cap how much of a backfill sits in front of a quiet tenant, and retry without creating a second copy of the same push.

An earlier system this owner ran put every tenant on a shared RabbitMQ queue. One tenant's backlog filled the buffer. Everyone else waited behind it, including after the workers were scaled, because the messages were already in the queue in the wrong order. A relay that published far faster than the CRM could drain made more copies: delay queues, a sweeper, and redelivery, all of the same logical push. Fairness applied after the damage was in the broker.

Kafka and NATS have the same shape at this size. They are a second queue in front of a queue we already have to write, because the push decision must commit with the canonical change.

The target rate is about 6 mutations per second steady, about 12 at a peak overlap (assumptions A2 and A5). A backfill is capped by the CRM, at tens of requests per second, not by the database.

## Decision

Workers claim `outbox` rows with `FOR UPDATE SKIP LOCKED`. The claim gives each ready tenant at most `quantum` rows (50) per batch, skips a connection that already has `max_inflight` leased rows, and orders priority 1 first inside a tenant. Which tenant is first in the rotation is a cursor in the worker's memory. Backoff is `available_at`. There is one row per `(connection_id, record_id, op)`, so a retry updates that row instead of enqueueing another.

A broker is the right next step when one Postgres primary cannot sustain the claim-and-complete rate. That is a few thousand claims per second sustained, or a set of consumer codebases that must not share the primary. Neither is this system. If a broker is introduced later, it should carry the same per-tenant claim cap. A single shared queue repeats the starvation lesson.

## Consequences

- No RabbitMQ in Compose, in Terraform, or on the cost line.
- No delay queues, no sweeper that republishes a copy, no shard map, no relay process.
- A worker crash releases the row when `lease_until` passes. The next claim sends the latest state.
- Fairness is visible in one query plan. It does not depend on how messages happened to be published.
- The primary does more small updates. At the rates above that is the cheap part.

## Alternatives

RabbitMQ with a consistent-hash exchange and a fair relay was the previous draft. It still let a tenant's messages occupy a shard, and the relay's publish rate was unrelated to the CRM's drain rate. The starvation the owner already hit is the reason that design is not the one we implement.

Kafka and NATS were rejected as a second log with a second retention story. Postgres retention is a delete of sent dirty rows, which are not a history.

One queue per tenant on a broker has the same fairness property as the SQL claim and the same operational cost as any broker. It is a later option if the primary becomes the bottleneck described above.
