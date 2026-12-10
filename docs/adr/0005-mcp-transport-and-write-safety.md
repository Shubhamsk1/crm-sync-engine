# ADR 0005: MCP transport and write safety

- Status: accepted
- Date: 2026-12-10

## Context

Agents search contacts and change deal stage. The same process must not be a way to read OAuth tokens, to write a field the tenant did not allow, or to fire a CRM call because a model saw a tool and called it twice.

The official Go SDK, `github.com/modelcontextprotocol/go-sdk/mcp`, is the intended library for stdio and streamable HTTP. Which protocol revision it speaks is STILL UNVERIFIED. The MCP milestone pins the version in `go.mod` after that check.

A dry-run followed by a second call with the same bearer token is the agent confirming itself. That stops an accidental single call. It does not stop a stolen token or a prompt-injected agent.

## Decision

The MCP server is a Go process on that SDK. Stdio is local only, with `CRM_SYNC_MCP_TOKEN`. The cluster, or the VM, serves streamable HTTP with `JSONResponse: true` and a bearer token. Authorization state is in Postgres. There is no session affinity.

Every client is bound to one tenant. Middleware sets `app.tenant_id` from the client row. `crm_mcp` is under row-level security.

`search_contacts` is a read of the canonical store. Results are allowlisted, the query must be at least two characters, and the tool description says the strings are untrusted CRM data. `update_deal_stage` is a write. `log_activity` is specified and ships with activities.

A write with `dry_run: true` stores a preview bound to the field name and the from/to values. It does not insert an outbox row. An unrelated change to the record does not invalidate it. A change to that field does. `GET /v1/approvals` is the inbox. Dry-run is not authorization.

Clients default to `requires_human_approval`. The confirmation stays `pending_approval` until `POST /v1/approvals/{id}` from the operator. The later commit call is rejected if the approval is missing, if the version moved, or if the client's write quota is spent. MCP elicitation is an allowed additional prompt to a human who is actually present. It is not a substitute for the approval row when the flag is on.

CRM credentials are never placed in a tool result, a trace, or an outbox row. `crm_mcp` has no privilege on `credentials`.

## Consequences

- A stolen token can still read allowlisted fields, inside the read quota. It cannot complete a write on a client that requires approval.
- An approved confirmation is single-use and version-bound. A stage change during the wait invalidates it.
- The interactive lag SLO starts when the commit is accepted, not when the preview was issued.
- Stdio on a shared machine is a local-trust decision. It is not how the VM is exposed.
- Denials are not deduped. A client-chosen request id is not a uniqueness key.

## Alternatives

A synchronous CRM write inside the tool was rejected. The latency would sit on the rate limiter, and a timeout would look like "maybe applied." The dirty set already solves that. MCP writes join it at priority 1 after approval.

Serving MCP from the `api` process was rejected so a chatty agent does not share the webhook process.

Treating the second tool call as a human gate was rejected. It is a preview. The human gate is the approval endpoint.
