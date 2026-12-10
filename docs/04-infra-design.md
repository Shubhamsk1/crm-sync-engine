# Infrastructure design

Local development is Docker Compose. The cloud target is one small EC2 instance in us-east-1 running that same Compose file, described in Terraform. Kubernetes is a scale-out path, not the MVP. A month is 730 hours (A9). Prices are on-demand list prices. Re-quote before purchasing. The EC2 rate below is the published Linux rate for `t4g.medium` in us-east-1 that has held at $0.0336 per hour; confirm it on the price list the week you apply the stack.

## Local Compose

`docker-compose.yml` at the repository root. Postgres, Redis, Prometheus, and Grafana. No broker.

```mermaid
flowchart LR
  api[api]
  wh[webhook-ingress]
  worker[worker]
  mcp[mcp]
  pg[(postgres)]
  redis[(redis)]
  prom[prometheus]
  graf[grafana]
  api --> pg
  wh --> pg
  worker --> pg
  worker --> redis
  mcp --> pg
  prom --> api
  graf --> prom
```

| Service | Image | Local port |
| --- | --- | --- |
| `postgres` | `postgres:16` | 5432 |
| `redis` | `redis:7` | 6379 |
| `prometheus` | `prom/prometheus` | 9091 |
| `grafana` | `grafana/grafana` | 3000 |

The laptop file does not run Caddy. The VM Compose file adds Caddy on ports 80 and 443 in front of the Go processes.

The Go processes run on the host during development (`go run`) and inside the same Compose file on the VM. `CRM_SYNC_ENV=local` may use `CRM_SYNC_KMS_MODE=local`, a key file that is gitignored. That mode exits when `CRM_SYNC_ENV=prod`.

Prometheus scrapes the process metrics ports. Grafana is provisioned with the Prometheus datasource. Dashboards land with the units that emit the series. A dashboard with no series yet is not shipped as an empty JSON file.

## The VM

One `t4g.medium` (2 vCPU, 4 GiB) in a public subnet, Elastic IP attached, security group allowing 22 from the operator, 80 and 443 from the internet, and nothing else. Caddy is the TLS terminator: it obtains a certificate with the ACME HTTP-01 challenge on port 80 and proxies 443 to `api`, `webhook-ingress`, and `mcp`. Webhook signatures and bearer tokens are not accepted on plaintext. Postgres and Redis listen on the Docker network only. The root volume is 40 GB gp3. systemd runs `docker compose up`. Nightly `pg_dump` goes to a private S3 bucket in the same region, retained 7 days.

```mermaid
flowchart TB
  internet[Internet]
  subgraph vpc [VPC]
    vm[EC2 t4g.medium]
  end
  s3[(S3 dumps)]
  kms[KMS CMK]
  internet --> vm
  vm --> s3
  vm --> kms
```

Terraform layout:

```
deploy/terraform/
  modules/network/
  modules/vm/
  modules/kms/
  modules/backup/
  envs/prod/
```

```hcl
module "kms" {
  source = "../../modules/kms"
  alias  = "alias/crm-sync-engine/prod"
}

module "vm" {
  source        = "../../modules/vm"
  instance_type = "t4g.medium"
  volume_gb     = 40
  region        = "us-east-1"
  kms_key_arn   = module.kms.arn
}

module "backup" {
  source      = "../../modules/backup"
  bucket_name = "crm-sync-engine-prod-dumps"
}
```

State lives in an S3 bucket and a DynamoDB lock created once, outside this root module. The sketch is not a copy-paste apply. `terraform validate` joins CI when the files exist.

OAuth tokens on the VM still use envelope encryption. The CMK is `alias/crm-sync-engine/prod`. A region loss takes the CMK with it, which matches the recovery story below. `CRM_SYNC_ENV=prod` is set by the unit file. The unit does not set `CRM_SYNC_FAULT_INJECT` or `CRM_SYNC_KMS_MODE`.

## Scale-out path

This is not what the first deploy runs.

When one VM is the bottleneck, move Postgres to RDS, Redis to ElastiCache, and the processes to ECS Fargate or to EKS on whatever Kubernetes release is in standard support at that time. Do not pin a release number in this document. Worker replicas scale on the count of pending `outbox` rows. A broker is still not the default. ADR 0002 names the claim rate that would justify one.

A rough order of magnitude for that later shape, not a quote: a small RDS instance, a single ElastiCache node, one NAT gateway, and two Fargate tasks lands in the low hundreds of dollars a month, most of it the NAT gateway and the database. The MVP bill below is the one we intend to pay.

## Observability

slog JSON to stdout. OpenTelemetry traces when `CRM_SYNC_OTEL_ENDPOINT` is set, otherwise a no-op provider so local runs start clean. Prometheus metrics on port 9090.

The series that matter for the MVP:

| Metric | Meaning |
| --- | --- |
| `crm_sync_webhook_requests_total` | `accepted`, `duplicate`, `unauthorized`, `error` |
| `crm_sync_webhook_duration_seconds` | Hint path |
| `crm_sync_outbox_pending` | Pending dirty rows, labeled `priority` |
| `crm_sync_outbox_oldest_pending_seconds` | Interactive lag |
| `crm_sync_ratelimit_acquire_total` | `granted`, `denied`, `daily`, `backend_down` |
| `crm_sync_ratelimit_backend_errors_total` | Redis errors |
| `crm_sync_ratelimit_rate` | Learned rate, label `connection` |
| `crm_sync_dlq_rows` | Open dead letters, label `tenant` |
| `crm_sync_mcp_tool_calls_total` | `tool`, `result` |
| `crm_sync_mcp_duration_seconds` | Handler latency, label `tool` |

Histograms are not labeled by tenant. `connection` on the rate gauge is bounded by the number of connections.

Alerts while the process is up:

| Alert | Condition | Page or ticket |
| --- | --- | --- |
| Webhook errors | 5xx ratio over 1% for 10 min | ticket |
| Interactive lag | oldest priority-1 pending age over 120 s for 10 min | ticket |
| Dead letters | any new open letter | ticket |
| Limiter backend | any Redis error for 5 min | ticket |
| Disk | root volume over 80% | ticket |

There is no paging integration in the MVP. The operator reads Grafana on the VM. A 99.9% burn alert pretended the single VM was a cluster. It is not.

## CI

GitHub Actions on pull requests and on `main`:

- `go test -race ./...`, including testcontainers against Postgres 16
- `go vet`
- `golangci-lint`
- Mermaid parse of `docs/`

Image build and a manual restart of the VM are the deploy. There is no GitOps cluster.

## Cost

One VM, one region, no broker, no NAT, no load balancer. The public IPv4 is the instance address.

| Line | Basis | USD / month |
| --- | --- | --- |
| EC2 `t4g.medium` | $0.0336 per hour × 730. Confirm on the price list before apply. | 24.53 |
| EBS gp3 40 GB | $0.08 per GB-month | 3.20 |
| Public IPv4 | $0.005 per hour × 730 | 3.65 |
| S3 dumps, 10 GB | $0.023 per GB-month | 0.23 |
| Data transfer out, 20 GB | $0.09 per GB after the free tier. Assumption: steady API payloads at A2 for 25 tenants fit in 20 GB. | 1.80 |
| KMS, one CMK | $1 | 1.00 |
| **Total** | | **34.41** |

The previous draft's 3-node broker and Multi-AZ RDS were most of a $1,475 bill. They are gone with the broker and with the second availability zone. The thing this bill does not buy is survival of an AZ loss.

## Backup and recovery

| Failure | What we have | RPO | RTO |
| --- | --- | --- | --- |
| Process crash | Compose restarts the process. Dirty rows are still in Postgres. | 0 | 2 min |
| VM disk loss | Restore the latest S3 dump onto a new instance from Terraform | up to 24 h | 4 h, operator runbook |
| Redis loss | Reseed buckets at the start fraction | none required | minutes |
| Region loss | Nothing. The dump bucket and the CMK are in us-east-1. | data loss | reconnect tenants and re-backfill |

Automated RDS snapshots were the previous draft's region story, and they lived in the same region as the database. Saying they survived a region loss was wrong. This design does not say it.

The runbook for disk loss is: apply Terraform, restore the dump, start Compose, run the poll. Tenants do not reconnect. The runbook for region loss is: new region, new CMK, tenants reconnect OAuth, backfill again.
