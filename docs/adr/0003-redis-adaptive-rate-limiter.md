# ADR 0003: Redis adaptive rate limiter

- Status: accepted
- Date: 2026-12-10

## Context

Every worker calls the same CRM connection, and the CRM counts them as one tenant. An in-process bucket on each process multiplies the allowed rate by the process count. A static sleep ignores `Retry-After`, ignores a daily budget, and stalls every tenant on that process.

HubSpot meters 110 requests per 10 seconds for a public OAuth app, plus a separate search limit. Salesforce meters a daily allocation. Pipedrive, later, meters a 2-second burst per token and a daily token cost that depends on the endpoint. The bucket has to learn, and it has to be shared.

AIMD is the showcase. A fixed bucket that only honors `Retry-After` would ship the MVP. We keep AIMD because the benchmark is supposed to show the rate finding the ceiling, and we keep the corrections that stop it collapsing under its own concurrency.

## Decision

One Lua script mutates every key for a connection. The keys share a hash tag, `rl:{<connection_id>}:bucket`, `rl:{<connection_id>}:daily`, `rl:{<connection_id>}:inflight`, and `rl:{<connection_id>}:search`. The script reads `redis.call('TIME')`. It does not trust the caller's clock.

Acquire checks the daily budget, refills, takes tokens, and takes an in-flight lease. If any step fails, nothing is consumed. There is no second script that refunds.

A 429 halves the rate at most once per provider window. The script stores `last_decrease_ms`. A 429 whose request was issued before that timestamp does not decrease again. The in-flight cap is what used to turn one burst of 429s into eight halvings.

Search calls use the search key and a search weight. Every other connector HTTP call uses the main key, including poll, fetch, refresh, schema provisioning, and the Salesforce Limits read. The weight is the endpoint cost. For Pipedrive that weight is the published token cost, not 1.

When Redis is down, acquire fails closed. Every tenant's outbound rows are parked 30 seconds out. Webhook accept, merge of a payload already in Postgres, and MCP search do not call Redis, so they continue.

## Consequences

- Scaling workers does not scale one tenant's request rate.
- A Redis failover pauses outbound sync for every tenant for about as long as the failover. On the MVP VM that is "Redis is down," and the pause is the intended behavior. A ban costs more than a pause.
- A missing key reseeds at 30% of the ceiling. Redis stores no canonical data.
- Floats are stored as strings. Redis coerces Lua numbers to integers.

## Alternatives

An in-process bucket was rejected because N processes would send N times the rate.

A Postgres row as the bucket would put a hot update on the same primary that serves the claim. The claim is the primary's job. The bucket is Redis's.

A fixed bucket without AIMD remains a reasonable deletion if the benchmark never needs the adaptive story. It is not the decision.
