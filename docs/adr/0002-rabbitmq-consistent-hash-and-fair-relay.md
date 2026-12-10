# ADR 0002: RabbitMQ, consistent-hash shards, fair relay

- Status: accepted
- Date: 2026-12-10

## Context

Workers need a queue of upserts and inbound events. Tenants share it. A tenant in backfill can have hundreds of thousands of pending rows, and a tenant next to them can have one interactive MCP write that has a 120-second lag SLO.

The ordering we actually need is per record, and it is enforced with idempotency keys and version vectors, not with a partition log. We do not need a totally ordered stream per tenant.

Kafka, NATS JetStream, and RabbitMQ can all move the bytes. The choice is about fairness, operational weight, and what Amazon MQ will actually run.

## Decision

RabbitMQ is the broker. A consistent-hash exchange, `crm.sync`, routes the key `t.{tenant_id}` onto 32 quorum queues. The consistent-hash plugin is on the Amazon MQ supported-plugin list, so this topology runs on the managed broker.

Fairness is not left to the hash. A hash pins a heavy tenant to one shard and then shares that shard fairly with whoever else landed there, which is not fairness. The outbox relay publishes with deficit round-robin: each active tenant receives the same quantum per tick, capped, priority 1 first inside a tenant's own quantum. A worker that cannot get a rate-limit token does not nack the message back to the head of the shard. It publishes to a TTL delay queue and acks. The delay queue dead-letters back to `crm.sync` with the original routing key.

Amazon MQ hosts the cluster (`mq.m5.large`, three nodes). The delayed-message plugin is not available there. We do not need it. TTL plus a dead-letter exchange is the delay mechanism, and it is the one AWS documents for this service.

## Consequences

- Queue count stays at 32 shards plus five delay queues plus a broker dead-letter queue, at 25 tenants and at 200.
- A hot tenant cannot fill the broker ahead of a quiet one, because the quiet one is published on the same tick.
- Rebalancing shards moves some tenants. Upserts are idempotent, so the move is safe. A topology test checks that a delayed message returns to the shard for its tenant.
- The relay is single-active. Throughput beyond one relay is a later problem. Year-1 aggregate ingest is about 6 mutations per second, and one backfill is capped by the CRM limiter well under what one relay publishing 500 messages per second per lone tenant can clear.
- We operate publisher confirms, quorum queues, and the sweeper that treats the broker as disposable.

## Alternatives

Kafka gives a durable log and consumer groups. We would then build the outbox relay anyway, plus partitioning, plus a delay mechanism (no native per-message delay), and we would run a cluster whose strength is replay of a long history we have deliberately chosen not to keep in the broker. The system of record is Postgres, retained on its own schedule. A log would be a second copy with a second retention story.

NATS JetStream is lighter than Kafka and has per-subject streams that map cleanly onto a tenant. At 200 tenants that is a subject-per-tenant design, which is the alternative below, plus a broker we would self-host. Amazon does not offer managed NATS. Self-hosting is the wrong default for a single operator when Amazon MQ already runs the topology we want.

One queue per tenant, with a fair dispatcher pulling from many queues, was the closest RabbitMQ alternative. At the design target it is 200 queues, which RabbitMQ can hold, and the fairness is obvious. The costs are dynamic queue declaration, consumer churn as tenants appear, and a dispatcher that must round-robin across a changing set. The relay already has that round-robin, and it has the backlog in Postgres where a `GROUP BY tenant_id` is a query rather than a queue-federation problem. Per-tenant queues earn their place if we later need a noisy tenant isolated onto dedicated worker CPU. Publish-rate fairness, which is the requirement, is the relay's job.

A consistent-hash exchange with no relay cap was rejected because it does not meet the fairness requirement. It only bounds the number of queues.
