# crm-sync-engine

crm-sync-engine is a multi-tenant Go service that synchronizes contacts and deals both ways between HubSpot and Salesforce, and exposes a permissioned MCP server so an agent can read and write that data without receiving CRM credentials. PostgreSQL is the system of record and the work queue. Redis holds a per-connection rate limit. The target is 20,000 to 100,000 record changes per tenant per day. The binding constraint is the CRM's rate limit. Pipedrive, then activities, follow the first pair.

## Quickstart

Requires Go 1.27 and Docker.

```bash
make up
make migrate
make test
CRM_SYNC_ENV=local go run ./cmd/api
```

`make up` starts Postgres, Redis, Prometheus, and Grafana. Grafana is at http://localhost:3000 (`admin` / `admin`, local only). The API listens on http://localhost:8080 and metrics on http://localhost:9090.

```bash
curl -s localhost:8080/healthz
curl -s localhost:9090/metrics | head
```

`/readyz` returns 200 once Postgres accepts a ping. `make lint` needs [golangci-lint](https://golangci-lint.run/) v2. `make down` removes the Compose volumes.

## Architecture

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
  subgraph compute [Workloads]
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

Polling is the source of truth. A webhook is a hint to fetch one record. Workers claim a dirty row from Postgres with `FOR UPDATE SKIP LOCKED`, at most a fixed share per tenant, and push the latest canonical state. Redis is only the rate limiter. One tenant's backlog cannot sit in a broker queue ahead of everyone else, because there is no broker queue.

## Design

- [High-level design](docs/01-hld.md) — scope, guarantees, flows, capacity, open questions.
- [Low-level design](docs/02-lld.md) — connector contract, claim SQL, three-way merge, MCP approval.
- [Database design](docs/03-database-design.md) — schema, grants, Redis keys.
- [Infrastructure design](docs/04-infra-design.md) — Compose, one VM, cost, recovery.
- [ADR 0001](docs/adr/0001-postgres-transactional-outbox.md) — the dirty row commits with the change.
- [ADR 0002](docs/adr/0002-postgres-work-queue.md) — why the queue is Postgres.
- [ADR 0003](docs/adr/0003-redis-adaptive-rate-limiter.md) — AIMD, and what a Redis outage stops.
- [ADR 0004](docs/adr/0004-three-way-field-merge.md) — conflicts.
- [ADR 0005](docs/adr/0005-mcp-transport-and-write-safety.md) — preview, then a person's approval.

## MVP roadmap

- [x] Foundation: module, schema, fake CRM, Compose, CI
- [ ] HubSpot and Salesforce connectors for contacts and deals, poll first, limiter on every HTTP call
- [ ] Worker claim, three-way merge, email match, schema provisioning
- [ ] MCP search and deal-stage updates with human approval, quotas, and audit
- [ ] Pipedrive, with create-intent dedupe and a duplicate detector
- [ ] Activities, after reference fields and external-id support are confirmed
- [ ] Benchmark harness and the 5× bar
- [ ] Chaos test: kill mid-push, inject 429 and 500
- [ ] Stretch: mapping suggester, eval set, human activation only

## License

MIT. Copyright (c) 2026 Shubham Kudekar. See [LICENSE](LICENSE).
