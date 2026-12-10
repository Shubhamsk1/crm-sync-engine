# crm-sync-engine

crm-sync-engine is a multi-tenant Go service that synchronizes contacts, deals, and activities both ways across HubSpot, Salesforce, and Pipedrive, and exposes a permissioned MCP server so an AI agent can read and write that data without receiving CRM credentials. PostgreSQL is the system of record, RabbitMQ distributes work, and Redis holds a per-connection rate limit. The target is 20,000 to 100,000 record changes per tenant per day. The binding constraint is the CRM's rate limit, and the design is built around staying inside it without losing a committed write or duplicating a record.

## Architecture

```mermaid
flowchart LR
  subgraph clients [Clients]
    agent[AI agent]
    operator[Operator]
  end
  subgraph edge [Edge]
    alb[Load balancer]
  end
  subgraph vendors [CRM APIs]
    hs[HubSpot]
    sf[Salesforce]
    pd[Pipedrive]
  end
  subgraph compute [Workloads]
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

HubSpot and Pipedrive call the webhook ingress. Salesforce Change Data Capture is pulled by the worker. Upserts go out through the worker, one rate-limited connection at a time. Agents talk only to the MCP server. The canonical record stays in Postgres. The broker carries identifiers, and a lost queue is replayed from the outbox.

## Design

- [High-level design](docs/01-hld.md) — problem, guarantees, flows, capacity, security.
- [Low-level design](docs/02-lld.md) — packages, connector contract, limiter, mapping, MCP tools, sequences.
- [Database design](docs/03-database-design.md) — schema, indexes, retention, Redis keys.
- [Infrastructure design](docs/04-infra-design.md) — Compose, EKS, Terraform sketch, cost, recovery.
- [ADR 0001](docs/adr/0001-postgres-transactional-outbox.md) — transactional outbox versus change data capture.
- [ADR 0002](docs/adr/0002-rabbitmq-consistent-hash-and-fair-relay.md) — RabbitMQ, shards, and the fair relay.
- [ADR 0003](docs/adr/0003-redis-adaptive-rate-limiter.md) — shared AIMD limiter.
- [ADR 0004](docs/adr/0004-per-field-conflict-resolution.md) — version vectors and source-of-truth.
- [ADR 0005](docs/adr/0005-mcp-transport-and-write-safety.md) — MCP transports and confirm-before-write.

## MVP roadmap

The design milestone is this set of documents. The boxes below are the build, in the order the design assumes.

- [ ] Go module, goose migrations, and the schema in the database design
- [ ] Connector interface, typed errors, and HubSpot, Salesforce, and Pipedrive implementations
- [ ] Transactional outbox, fair relay, and the RabbitMQ topology
- [ ] Worker, batcher, idempotency keys, and dead-letter replay
- [ ] Redis rate limiter with AIMD, daily budget, and in-flight leases
- [ ] Field mapping and per-field conflict resolution, including echo suppression
- [ ] Webhook ingress, signature checks, and the polling fallback state machine
- [ ] MCP server: `search_contacts`, `update_deal_stage`, `log_activity`, scopes, dry-run, audit
- [ ] Docker Compose, Helm chart, and the Terraform stack
- [ ] GitHub Actions: tests, migration check, image build, manual production approval
- [ ] Benchmark harness and the 5× bar against the fake CRM
- [ ] Chaos test: kill mid-sync, inject 429 and 500, prove no duplicates and no lost writes
- [ ] Stretch: LLM field-mapping suggester, eval set, human activation only

## License

MIT. Copyright (c) 2026 Shubham Kudekar. See [LICENSE](LICENSE).
