# Infrastructure design

The runtime is one AWS region, us-east-1, three availability zones. Local development is Docker Compose. Production is EKS, Helm, and a small Terraform stack. The workload is rate-limit bound (assumption set A in the [high-level design](01-hld.md)), so this stack is sized for high availability of a small control plane, not for a large compute tier.

Prices are on-demand list prices in us-east-1. A month is 730 hours (A9). Each line cites the list it was taken from. Re-quote before purchasing. This is a cost model, not a bill.

## Deployment

```mermaid
flowchart TB
  internet[Internet]
  subgraph vpc [VPC 10.40.0.0/16]
    alb[Public ALB]
    subgraph private [Private subnets in three AZs]
      nodes[EKS nodes]
      rds[(RDS PostgreSQL Multi-AZ)]
      redis[(ElastiCache primary and replica)]
      mq[[Amazon MQ RabbitMQ cluster]]
    end
  end
  kms[KMS]
  secrets[Secrets Manager]
  internet --> alb --> nodes
  nodes --> rds
  nodes --> redis
  nodes --> mq
  nodes --> kms
  secrets --> nodes
```

| Piece | Choice | Why this one |
| --- | --- | --- |
| Compute | EKS, Kubernetes 1.31 or the current standard-support release, three `m6i.large` nodes | One node per AZ. The five deployments fit, and a node loss still leaves quorum for the pods that have PDBs. |
| Database | RDS PostgreSQL 16, `db.r6g.large`, Multi-AZ, gp3 200 GB to start, autoscaling cap 1 TB | Synchronous standby gives RPO 0 across AZ failover. 200 GB is the year-1 capacity from the high-level design. The cap is the 200-tenant book. |
| Cache | ElastiCache for Redis, `cache.t4g.small`, primary plus replica | The data is a few hundred hashes. The replica is for failover, not for limiter reads. |
| Broker | Amazon MQ for RabbitMQ, `mq.m5.large`, 3-node cluster, 50 GB EBS per node | Consistent-hash exchange is on the [supported plugin list](https://docs.aws.amazon.com/amazon-mq/latest/developer-guide/rabbitmq-basic-elements-plugins.html). The delayed-message plugin is not, and the design does not use it. TTL queues plus a dead-letter exchange are the delay path, which AWS documents for this broker. |
| Edge | One ALB | Webhooks, admin API, and MCP HTTP. Metrics stay off the ALB. |
| Encryption keys | One KMS CMK per environment | Envelope encryption of OAuth tokens. |
| Registry | ECR | One image, `crm-sync-engine`, many commands. |

A single-node `mq.m5.large` would save the cost of two brokers, about $420 a month, and our sweeper would eventually replay from Postgres. It would also drop the broker during an AZ event and blow the 120-second interactive lag SLO for as long as the restore took. The 99.9% ingest target has about 43 minutes of error budget a month, and a broker restore plus a backlog drain does not fit in that. The cluster is the availability choice. Throughput does not require `mq.m5.large`. It is the smallest node type we are willing to run as a production cluster.

Self-hosted RabbitMQ on EKS was the alternative. It is cheaper and it would let us run quorum delay queues. It also means we own disk alarms, cluster upgrades, and split-brain. For a single operator, Amazon MQ is the better on-call. ADR 0002 records the broker choice. This paragraph records the hosting choice.

## Local Docker Compose

Compose is the staging environment. There is no second AWS account in the small deployment. A namespace called `staging` on the production cluster is a later split, made when a prod SLO is actually threatened by a test, not before.

```mermaid
flowchart LR
  wh[webhook-ingress]
  api[api]
  mcp[mcp]
  worker[worker]
  relay[outbox-relay]
  pg[(postgres)]
  redis[(redis)]
  mq[[rabbitmq]]
  prom[prometheus]
  graf[grafana]
  wh --> pg
  api --> pg
  mcp --> pg
  relay --> pg
  relay --> mq
  worker --> mq
  worker --> redis
  worker --> pg
  prom --> wh
  prom --> worker
  graf --> prom
```

| Service | Image | Ports on localhost | Notes |
| --- | --- | --- | --- |
| `postgres` | `postgres:16` | 5432 | Volume `pgdata`. Migrations run from `migrate` once, before the apps. |
| `redis` | `redis:7` | 6379 | No persistence required. A flush reseeds buckets at the start fraction. |
| `rabbitmq` | `rabbitmq:3.13-management` | 5672, 15672 | Consistent-hash plugin enabled. Definitions file declares the exchanges and queues from the low-level design so a laptop matches Amazon MQ. |
| `webhook-ingress` | local build | 8081 | `CRM_SYNC_ENV=local` |
| `api` | local build | 8080 | |
| `worker` | local build | metrics 9090 | Two replicas in Compose are optional. One is enough to develop. |
| `outbox-relay` | local build | metrics 9090 | One replica. The advisory lock still works with two, and a second is how we test failover. |
| `mcp` | local build | 8082 | Streamable HTTP. Stdio is `go run ./cmd/mcp -transport=stdio` from the host, not a Compose service. |
| `prometheus` | `prom/prometheus` | 9091 | Scrapes the process metrics ports. |
| `grafana` | `grafana/grafana` | 3000 | Dashboards provisioned from `deploy/grafana`. |

Provider sandboxes are reached from the laptop. Tokens in Compose are still envelope-encrypted, with a local KMS stand-in: `CRM_SYNC_KMS_MODE=local` uses a key file that Compose mounts and that is gitignored. `CRM_SYNC_KMS_MODE=local` is refused when `CRM_SYNC_ENV=prod`, same pattern as the fault-injection hooks.

The fake CRM used by the benchmark and the chaos test is an in-process `internal/fake` implementation. Compose does not need a mock CRM container for the unit and package tests. An optional `fake-crm` service exists for an end-to-end run that wants a real HTTP hop.

## Kubernetes

Namespace `crm-sync`. One image. Five deployments.

```mermaid
flowchart TB
  subgraph ns [namespace crm-sync]
    wh[webhook-ingress min 2]
    api[api min 2]
    mcp[mcp-server min 2]
    relay[outbox-relay min 2 one leader]
    worker[worker min 2]
    keda[KEDA ScaledObject]
  end
  keda --> worker
```

| Deployment | Command | Replicas | Scaling | Service |
| --- | --- | --- | --- | --- |
| `webhook-ingress` | `/usr/local/bin/webhook-ingress` | min 2, max 6 | HPA, CPU 60% | ClusterIP, ALB path `/webhooks/*` |
| `api` | `/usr/local/bin/api` | min 2, max 6 | HPA, CPU 60% | ClusterIP, ALB path `/v1/*` |
| `mcp-server` | `/usr/local/bin/mcp` | min 2, max 6 | HPA, CPU 60% | ClusterIP, ALB path `/mcp` |
| `outbox-relay` | `/usr/local/bin/outbox-relay` | 2 | fixed | none. One leader via advisory lock. |
| `worker` | `/usr/local/bin/worker` | min 2, max 16 | KEDA on queue depth | none |

Pod disruption budgets: `minAvailable: 1` on `webhook-ingress`, `api`, `mcp-server`, and `worker`. The relay PDB is `minAvailable: 1` as well, so a node drain cannot take both replicas.

Worker termination grace is 30 seconds, matching the drain in the low-level design. The other deployments use 20 seconds. Readiness is `/readyz` on the HTTP processes and a Postgres ping for the relay and the worker.

KEDA scales the worker on the RabbitMQ scaler, pointed at the Amazon MQ management endpoint on port 15671 inside the VPC. The trigger value is the sum of ready messages on queues matching `crm.sync.shard.`. Target: 100 ready messages per replica. Scale-up stabilization 30 seconds, scale-down stabilization 5 minutes, so a single backfill burst does not flap the replica count. The Prometheus plugin on Amazon MQ is the dashboard source (`rabbitmq_queue_messages_ready`). KEDA does not scrape it. Two sources, one fact, and the management API is the one KEDA already knows how to query.

The relay is not scaled on lag. A second active relay would double-apply the quantum. Two replicas exist so a pod death hands the advisory lock over on the next tick.

A CronJob `retention` runs `cmd/retention` at 07:00 UTC. A CronJob `partition-check` is the same binary's `--check` mode, hourly, and it pages if the default partition of `outbox`, `inbound_events`, or `audit_log` has any rows.

### Helm layout

```
deploy/helm/crm-sync-engine/
  Chart.yaml
  values.yaml
  values-prod.yaml
  templates/
    webhook-ingress-deployment.yaml
    api-deployment.yaml
    mcp-deployment.yaml
    relay-deployment.yaml
    worker-deployment.yaml
    services.yaml
    ingress.yaml
    pdb.yaml
    servicemonitor.yaml
    scaledobject.yaml
    externalsecret.yaml
    retention-cronjob.yaml
    serviceaccount.yaml
```

`values-prod.yaml` carries replica bounds, the RDS endpoint, the broker endpoint, and the KMS key id. It does not carry secrets. Secrets come from External Secrets.

Resource requests, set so three `m6i.large` nodes (2 vCPU, 8 GiB each, about 6 vCPU and 24 GiB schedulable after system daemons) can hold the minimum footprint plus Prometheus and the ESO controller:

| Deployment | CPU request | Memory request |
| --- | --- | --- |
| `webhook-ingress` | 100m | 128Mi |
| `api` | 100m | 128Mi |
| `mcp-server` | 100m | 128Mi |
| `outbox-relay` | 100m | 128Mi |
| `worker` | 200m | 256Mi |

Minimum footprint is about 1.2 vCPU and 1.5 GiB of requests before Prometheus. A backfill scaling workers to 16 would ask for 3.2 vCPU of workers alone, which is the signal to add a node, and the cluster autoscaler is configured with a max of 6 nodes. Year-1 steady state stays on 3.

## Terraform sketch

```
deploy/terraform/
  modules/network/        VPC, three private and three public subnets, two NAT gateways
  modules/eks/            cluster, managed node group, IRSA roles
  modules/rds/
  modules/elasticache/
  modules/amazonmq/
  modules/kms/
  envs/prod/              one environment. Compose is the other environment.
```

The prod root module composes those modules. Abbreviated so a reviewer can see the shape. It is not a copy-paste apply. Real files land with the infrastructure milestone, and `terraform validate` joins CI then.

```hcl
module "network" {
  source = "../../modules/network"
  cidr   = "10.40.0.0/16"
  azs    = ["us-east-1a", "us-east-1b", "us-east-1c"]
}

module "kms" {
  source = "../../modules/kms"
  alias  = "alias/crm-sync-engine/prod"
}

module "rds" {
  source            = "../../modules/rds"
  engine_version    = "16"
  instance_class    = "db.r6g.large"
  multi_az          = true
  allocated_storage = 200
  max_allocated_storage = 1000
  storage_type      = "gp3"
  kms_key_arn       = module.kms.arn
  subnet_ids        = module.network.private_subnet_ids
}

module "elasticache" {
  source         = "../../modules/elasticache"
  node_type      = "cache.t4g.small"
  engine         = "redis"
  engine_version = "7.1"
  replicas       = 1
  subnet_ids     = module.network.private_subnet_ids
}

module "amazonmq" {
  source          = "../../modules/amazonmq"
  engine          = "RabbitMQ"
  engine_version  = "3.13"
  instance_type   = "mq.m5.large"
  deployment_mode = "CLUSTER_MULTI_AZ"
  subnet_ids      = module.network.private_subnet_ids
}

module "eks" {
  source     = "../../modules/eks"
  version    = "1.31"
  subnet_ids = module.network.private_subnet_ids
  node_type  = "m6i.large"
  node_min   = 3
  node_max   = 6
}
```

`engine_version = "3.13"` is the floor this topology was written against: the consistent-hash plugin, quorum shard queues, and classic delay queues with TTL and a dead-letter exchange. At apply time, pick the newest Amazon MQ RabbitMQ version that still ships that plugin. A later 4.x engine is fine once the topology test has passed against it. Compose stays on `rabbitmq:3.13-management` so the local broker matches the floor.

State lives in an S3 bucket with a DynamoDB lock, created by hand once, outside this root module, so the root module is not responsible for the bucket it stores its own state in.

## Networking and secrets

- Public subnets hold the ALB and two NAT gateways, one in `us-east-1a` and one in `us-east-1b`. The third AZ uses the second NAT. A third NAT would add about $33 a month for a path webhook traffic does not use: webhooks arrive at the ALB, and the NAT exists for outbound CRM calls.
- Private subnets hold nodes, RDS, ElastiCache, and Amazon MQ. No public IPs on the nodes.
- Security groups: ALB accepts 443 from the internet. Nodes accept from the ALB on 8080. RDS accepts 5432 from the node group only. ElastiCache accepts 6379 from the node group only. Amazon MQ accepts 5671 and 15671 from the node group only.
- TLS from the ALB to the internet via ACM. TLS from nodes to RDS, ElastiCache, and Amazon MQ. The processes verify certificates.
- IRSA roles: one for the app pods (`kms:Decrypt`, `kms:GenerateDataKey` on the CMK), one for External Secrets (`secretsmanager:GetSecretValue` on the prefix `crm-sync-engine/prod/`).
- External Secrets Operator syncs Secrets Manager into Kubernetes secrets: database URL, broker URL, Redis address, operator bootstrap, Grafana admin. OAuth client secrets for our HubSpot and Salesforce apps live here too. Tenant OAuth tokens do not. Those are rows in `credentials`, wrapped by KMS, and they never become a Kubernetes secret.
- The CMK alias is `alias/crm-sync-engine/prod`. Envelope encryption is specified in the high-level design. Key rotation is the KMS annual rotation flag. A rotated CMK still decrypts old data keys, which is what makes rotation safe for envelope encryption.

`CRM_SYNC_ENV=prod` is set by the Helm chart. The chart does not have a value for `CRM_SYNC_FAULT_INJECT` or `CRM_SYNC_KMS_MODE`. The process exits if either appears in production.

## Observability

OpenTelemetry SDK in each process, OTLP to an in-cluster collector, traces stored in Grafana Tempo beside the kube-prometheus-stack. Metrics are Prometheus, scraped by a ServiceMonitor on port 9090. Grafana dashboards are JSON in `deploy/grafana` and are provisioned on startup. We run Prometheus in the cluster rather than Amazon Managed Prometheus because the series count at 200 tenants is small (a few hundred rate gauges, plus cluster metrics) and a second managed service would cost more than the node headroom it needs. Moving to AMP is a hosting change, not a metric-name change.

Traces cross the outbox. The relay copies the W3C `traceparent` onto the AMQP headers, and the worker starts a consumer span as a child. A webhook accept and the later CRM upsert are one trace when the header survives. The outbox column `trace_id` is the fallback when a message is replayed hours later and the original trace is gone.

### Metrics

Labels stay low-cardinality. `connection` is a connection UUID, bounded by A1 at a few hundred. `tenant` appears on the dead-letter gauge only. Histograms are labeled by `crm` and `op`, never by tenant.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `crm_sync_webhook_requests_total` | counter | `crm`, `result` | `accepted`, `duplicate`, `unauthorized`, `error` |
| `crm_sync_webhook_duration_seconds` | histogram | `crm` | Accept path, SLO p99 200 ms |
| `crm_sync_inbound_apply_total` | counter | `crm`, `object`, `result` | `applied`, `duplicate`, `rejected` |
| `crm_sync_outbound_upsert_total` | counter | `crm`, `object`, `result` | `applied`, `retry`, `dead` |
| `crm_sync_outbound_batch_size` | histogram | `crm` | Records per `BatchUpsert` call |
| `crm_sync_crm_request_duration_seconds` | histogram | `crm`, `op` | Provider HTTP |
| `crm_sync_ratelimit_acquire_total` | counter | `result` | `granted`, `denied`, `daily`, `backend_down` |
| `crm_sync_ratelimit_backend_errors_total` | counter | none | Redis errors. This is the page. |
| `crm_sync_ratelimit_rate` | gauge | `connection` | Learned rate |
| `crm_sync_ratelimit_429_total` | counter | `crm` | Provider 429 and 423 |
| `crm_sync_outbox_pending` | gauge | `priority` | Rows in `pending` |
| `crm_sync_outbox_oldest_pending_seconds` | gauge | `priority` | Interactive lag input |
| `crm_sync_sync_lag_seconds` | histogram | `crm`, `object`, `direction` | Commit to applied |
| `crm_sync_dlq_rows` | gauge | `tenant` | Open dead letters |
| `crm_sync_mcp_duration_seconds` | histogram | `tool` | MCP handler latency, search SLO included |
| `crm_sync_mcp_tool_calls_total` | counter | `tool`, `result` | `allowed`, `denied`, `preview`, `queued` |
| `crm_sync_mcp_confirmations_total` | counter | `tool`, `result` | `issued`, `consumed`, `expired`, `mismatch` |
| `crm_sync_idempotency_dedupes_total` | counter | `scope` | Conflicts on the unique key |
| `crm_sync_conflicts_total` | counter | `object`, `policy`, `result` | `accepted`, `rejected`, `tie_break` |
| `crm_sync_worker_inflight` | gauge | none | HTTP calls in flight |
| `crm_sync_relay_published_total` | counter | none | Confirmed publishes |
| `crm_sync_poll_gap_records_total` | counter | `crm`, `object` | Reconciliation gaps |

`crm_sync_ratelimit_acquire_total` deliberately has no `connection` label. The per-connection story is the rate gauge. A counter per connection per result would dominate the series count for no alerting benefit.

### Dashboards

1. **Sync lag.** `crm_sync_sync_lag_seconds` p95 by direction, oldest pending by priority, inbound apply rate, outbound upsert rate.
2. **Rate limits.** Learned rate per connection, 429 rate, acquire denials, pause keys, daily remaining from a log-based panel fed by the worker's structured log of header updates (the daily hash is not exported as a metric per connection beyond the gauge of connections currently paused for `daily`).
3. **Queues.** `rabbitmq_queue_messages_ready` per shard, delay-queue depth, broker DLQ depth, relay publish rate, outbox pending.
4. **MCP and audit.** Tool calls by result, confirmation mismatches, search latency from the HTTP histogram `crm_sync_mcp_duration_seconds` (this is the MCP server's own HTTP histogram, labeled `tool`).
5. **RED.** Webhook and admin API rate, errors, duration. RDS CPU, connections, and disk. Redis evictions, which should stay at zero. An eviction on this cache means the TTL policy is wrong, because the working set is tiny.

### Alerts and SLOs

| Alert | Condition | For | Page or ticket |
| --- | --- | --- | --- |
| Webhook availability burn | 5xx / (accepted + 5xx) over 1 h projects a 30-day burn of the 99.9% budget | 15 min | page |
| Webhook slow | p99 of `crm_sync_webhook_duration_seconds` over 200 ms | 10 min | ticket |
| Interactive lag | `crm_sync_outbox_oldest_pending_seconds{priority="1"}` over 120 | 10 min | page |
| Outbox stuck | any `published` row older than 60 min, which is also the sweeper threshold. Alert at 45 min so a person sees it before the sweeper hides it | 5 min | page |
| Dead letters | any new open letter | 0 min | ticket |
| Dead letters spiking | more than 50 inserts in 10 min | 0 min | page |
| Limiter backend | any increase of `crm_sync_ratelimit_backend_errors_total` | 5 min | page |
| 429 ratio | 429s / CRM calls over 5% | 15 min | ticket |
| Daily budget | a connection parked for daily exhaustion | 0 min | ticket |
| Default partition | retention `--check` finds rows | 0 min | page |
| RDS | CPU over 80%, or free storage under 20% of allocated | 15 min | page |
| Redis evictions | evictions over 0 | 5 min | page |

SLO objectives are the non-functional table in the high-level design. The burn alert uses a 1-hour window against the 30-day 99.9% target, which is a coarse burn rather than a multi-window one. Multi-window burn alerts are a follow-on once there is a real error budget to look at. Shipping a complicated burn expression against zero traffic would only page on deploys.

## CI/CD

GitHub Actions. One workflow file `/.github/workflows/ci.yml`, added with the first code milestone.

```mermaid
flowchart LR
  pr[Pull request] --> checks[Tests, lint, migrations, mermaid]
  checks --> merge[Merge to main]
  merge --> image[Build image and push to ECR]
  image --> hold[Manual approval]
  hold --> prod[Helm upgrade prod]
```

On a pull request:

- `go test ./...` and `go vet`
- `golangci-lint`
- `govulncheck`
- goose up, then the schema integration test, against a Postgres 16 service container
- the Redis Lua scripts against a Redis 7 service container
- the queue topology test against a RabbitMQ 3.13 service container with the consistent-hash plugin
- a Mermaid parse of every fence in `docs/`
- `terraform validate` in `envs/prod` once the stack exists, with `-backend=false`

On main, after the same checks: build the image, tag it with the git SHA, push to ECR. Deploy is a manual GitHub Environment approval named `prod`, then `helm upgrade --install` with `values-prod.yaml`. There is no automatic production deploy. A bad mapping activation is an operator API call, not a deploy, and a bad image is the thing the approval is there to stop.

The docs-only milestone does not add the workflow. A workflow that expects `go test` to pass on a repository with no Go files would fail every run.

## Environments

| Environment | Where | Data |
| --- | --- | --- |
| `local` | Compose on a laptop | Disposable. `CRM_SYNC_KMS_MODE=local` allowed. Fault injection allowed. |
| `prod` | The stack above | Real tenant tokens. Fault injection refused. Local KMS mode refused. |

Two environments are enough while there is one operator and no external tenant. A `staging` namespace with its own RDS is the first thing to add before a second person can deploy.

## Cost of the small production stack

On-demand, us-east-1, 730-hour month. No reserved instances, no savings plan. Those are a purchasing choice after the stack has run for a month, and they do not change the design.

| Line | Basis | USD / month |
| --- | --- | --- |
| EKS, standard support | $0.10 per cluster-hour | 73.00 |
| EC2 `m6i.large` × 3 | $0.096 per hour, Linux, list sampled 2026-12-10 | 210.24 |
| EBS gp3 for nodes, 40 GB × 3 | $0.08 per GB-month | 9.60 |
| RDS PostgreSQL `db.r6g.large` Multi-AZ | Single-AZ list $0.225 per hour sampled 2026-12-08, Multi-AZ at 2× | 328.50 |
| RDS gp3 200 GB Multi-AZ | $0.115 per GB-month × 400 GB. Confirm the storage SKU at purchase. | 46.00 |
| ElastiCache `cache.t4g.small` × 2 | $0.0256 per node-hour, the 2026-11-25 list price reported for this node class on the Valkey engine. Confirm the Redis engine SKU before purchase. Same node shape. | 37.38 |
| Amazon MQ `mq.m5.large` × 3 | $0.288 per instance-hour, RabbitMQ, list publication 2026-09-11 | 630.72 |
| Amazon MQ EBS 50 GB × 3 | $0.10 per GB-month, the RabbitMQ rate in the AWS pricing example | 15.00 |
| ALB | $0.0225 per hour plus one LCU at $0.008 per hour. A7 and the webhook SLO keep us near one LCU. | 22.27 |
| NAT gateways × 2 | $0.045 per hour | 65.70 |
| NAT data processing | 120 GB. Derivation: 15,000,000 record operations a month × 4 KB × two directions is about 112 GB. Rounded up. | 5.40 |
| Public IPv4 × 2 | $0.005 per hour, the two NAT addresses | 7.30 |
| KMS, one CMK | $1 per month, request charges negligible at this decrypt rate | 1.00 |
| Secrets Manager, 8 secrets | $0.40 per secret | 3.20 |
| CloudWatch logs, 10 GB ingested | $0.50 per GB. Application logs beyond this go to the in-cluster Loki only if we add it. The baseline is CloudWatch for the control plane and the app JSON logs. | 5.00 |
| Cross-AZ allowance | $15, assumption: identifier-sized broker traffic and RDS Multi-AZ replication, which AWS does not bill separately. The allowance covers roughly 1.5 TB at $0.01 per GB and is above the year-1 volume. | 15.00 |
| **Total** | | **1,475.31** |

The broker is $646 of that and the database is $375. Cutting the broker to one node drops the total by about $420 and drops the availability claim, as discussed above. Cutting RDS to single-AZ saves about $164 of instance plus the doubled storage and gives up RPO 0 on an AZ loss. Neither cut is in the baseline.

Not in the total, and called out so they are not forgotten: data transfer out to the public internet beyond the NAT processing charge (CRM responses are the bulk of it and are covered by the NAT line's GB; the first 100 GB of regional egress to the internet is the part to re-check), ACM (no charge for public certificates), and ECR storage of a handful of images (under a dollar). Grafana, Prometheus, and the OTel collector run on the same three nodes and have no line of their own.

## Backup and disaster recovery

| Store | What failure it survives | Mechanism | RPO | RTO |
| --- | --- | --- | --- | --- |
| Postgres, committed rows | AZ loss | RDS Multi-AZ, synchronous | 0 | 15 min budget |
| Postgres, region loss | Region | Automated backups, 7 days, PITR | up to 24 h, the snapshot age we accept under A10 | 24 h, manual |
| RabbitMQ | Node or AZ | Quorum shard queues on a 3-node cluster | 0 for messages the broker accepted | minutes, inside the AZ budget |
| RabbitMQ | Whole broker | It is not the system of record. Sweeper returns `published` rows with no outcome to `pending` after 60 min. | the un-swept window, 60 min, and only for messages whose outbox mark and whose broker copy diverged | the sweeper interval |
| Redis | Anything | Reseed at the start fraction | not applicable. No canonical data. | the time to recreate the replication group, minutes |
| Secrets and CMK | AZ | AWS-managed, multi-AZ | 0 | AWS control-plane recovery |
| Container image | Region | ECR is regional. A rebuild from the git SHA is the recovery. | 0 if the git remote is up | the CI build, under 15 min |

PITR retention is 7 days. Snapshot storage up to the size of the database is included in the RDS price. We do not copy snapshots cross-region in the MVP. That copy is the first change if A10 is ever revoked, and it is a Terraform flag, not a schema change.

A region-loss drill is a documented runbook, not an automated test: restore the latest snapshot into a new stack from the Terraform root, point the Helm values at the new endpoints, and replay. The runbook's acceptance is that a webhook accepted before the snapshot is present, and that a webhook accepted after it is not, which is the RPO we already stated. Running that drill is an operational task for after the stack exists. It is not a gap in the design.

The broker and Redis being disposable is the property that keeps this runbook short. The thing we restore is Postgres, plus the KMS key that can unwrap the credential rows inside it. Losing the key and losing the database are the two failures we do not have a technical workaround for. Key deletion has a waiting period. The CMK's deletion window stays at the AWS default of 30 days, and the operator does not shorten it.
