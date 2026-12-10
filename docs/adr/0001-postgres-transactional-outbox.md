# ADR 0001: The dirty row commits with the change

- Status: accepted
- Date: 2026-12-10

## Context

A sync decision has two effects that must not diverge. The canonical row changes, and a specific CRM connection must be pushed the new state. Those effects used to be described as "a database write plus a message." At this volume the message is unnecessary. What must be atomic is the decision that a connection is dirty.

Change data capture was the alternative that avoids writing that decision explicitly: read the WAL and derive the push. That adds a connector, a slot, and a second pipeline that can lag until it threatens the primary. At about 500,000 mutations a day (assumption A2 times A1) the WAL volume does not pay for that.

## Decision

The outbox is a dirty set in Postgres. The merge transaction updates canonical state and upserts one `outbox` row per destination connection, unique on `(connection_id, record_id, op)`. The row stores ids and the canonical `state_version`. It does not store field values. The worker reads the canonical row when it claims the dirty row and pushes that state.

Webhook accept uses the same table. The provider gets a 200 only after the fetch-hint row has committed.

There is no broker publish step. ADR 0002 records why.

## Consequences

- A committed canonical change has a committed push decision. Recovery is "read `outbox`."
- A second edit of the same record updates the same row. Workers cannot push two versions of it at once.
- Completion deletes the row only when `state_version` is still the version that was claimed. Otherwise the row stays and the next claim sends the newer state.
- Publishing is not a concept. The remaining at-least-once behavior is the CRM HTTP call itself, covered by the correlation-id upsert on HubSpot and Salesforce.

## Alternatives

Change data capture was rejected for the operational surface above. Writing a queue message before the database commit was rejected because a crash between the two leaves nothing to repair from. Keeping an append-only event outbox plus a broker was rejected in ADR 0002.
