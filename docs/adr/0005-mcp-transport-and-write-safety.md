# ADR 0005: MCP transport and write safety

- Status: accepted
- Date: 2026-12-10

## Context

Agents need to search contacts and to change a deal stage or log an activity. The same process that serves them must not be a way to read OAuth tokens, to write a field the tenant did not allow, or to fire a CRM call as a side effect of a confused tool invocation. The official Go SDK, `github.com/modelcontextprotocol/go-sdk/mcp`, speaks stdio and streamable HTTP, including the stateless mode added for protocol 2026-07-28.

Two transports are in use in the wild. Stdio is what a local agent spawns. Streamable HTTP is what a remote agent connects to. Picking one would mean either "no local dev" or "no hosted agent."

## Decision

The MCP server is a Go process using that SDK. Stdio is for local development, with the bearer token in `CRM_SYNC_MCP_TOKEN`. Streamable HTTP is the cluster deployment, `JSONResponse: true`, bearer token on `Authorization`. The handler is stateless. Authorization state is in Postgres, so there is no session affinity and the 2026-07-28 stateless mode is acceptable.

Every client is bound to one tenant. The middleware sets `app.tenant_id` from the client row and the database's row-level security is the backstop. Tools are `search_contacts` (read), `update_deal_stage` (write), and `log_activity` (write). A missing scope row denies the call.

Writes require `dry_run`. A preview stores a confirmation row with a hash of the arguments and a 5-minute expiry, and writes an audit row. The follow-up call has to present the same arguments and the confirmation id. The consume, the canonical write, the outbox row, and the audit row commit together. There is no write path that calls a CRM directly.

Search reads the canonical store. It does not call the CRM. The response contains only allowlisted fields.

CRM credentials are never copied into a tool result, a prompt, a trace, or an outbox payload. The MCP database role has no `GRANT` on `credentials`.

## Consequences

- An agent that retries a confirm does not apply twice. The confirmation row is single-use, and the idempotency key is `mcp:{client_id}:{confirmation_id}`.
- An agent cannot skip the preview by omitting `dry_run`. The call is rejected.
- Stolen bearer tokens still cannot read another tenant, and they cannot write without a second call that a person or a careful agent has to make. They can read allowlisted fields. Disabling the client is the revocation, and we store only the token hash.
- Stdio on a shared machine is a local-trust decision. It is not deployed in the cluster.
- The interactive lag SLO starts at the queued response, not at a synchronous CRM call. Agents have to tolerate `status: queued`.

## Alternatives

A synchronous CRM write inside the tool call was rejected. It would put the agent's latency on the rate limiter, hold a worker slot for the whole round trip, and make a timeout look like "maybe applied." The outbox already solves that problem for sync. MCP writes join the same path at priority 1.

Serving MCP from the `api` process was rejected. Webhook accept and operator calls have their own SLOs, and a chatty agent should not share their event loop. It is a separate deployment of the same image.

Rolling our own JSON-RPC instead of the official SDK was rejected. The SDK already implements both transports and the protocol versions we have to speak. Authz is ours, and it sits in middleware in front of the SDK, which is the split we want.
