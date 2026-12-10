# ADR 0001: Postgres transactional outbox

- Status: accepted
- Date: 2026-12-10

## Context

A sync write has two effects that must not diverge. The canonical row in Postgres has to change, and a CRM upsert has to be requested. Those two stores do not share a transaction. The failure we refuse is the one where we commit the canonical change and then lose the request, or send the request and then lose the record of it.

Two shapes are on the table. A transactional outbox inserts the request in the same Postgres transaction as the canonical change, and a relay publishes it. Change data capture reads the Postgres WAL with something like Debezium and publishes whatever committed.

## Decision

The engine uses a transactional outbox. The table is `outbox`. The relay is a separate process, `outbox-relay`, and it is the only publisher. The broker message carries identifiers, including `outbox_created_at` and `outbox_id`. The worker loads field values from Postgres at send time.

Inbound webhooks use the same table. The provider gets a 200 only after the outbox row has committed.

## Consequences

- A committed canonical change has a committed request. Crash recovery is "read `outbox`," which is a table we control.
- The relay is a component we operate. It holds a short transaction across a publisher confirm, never across a CRM call. One replica is the leader, via a Postgres advisory lock.
- Publishing is at-least-once. The idempotency key and the CRM upsert make the duplicate converge. That split is described in the high-level design and is not restated as exactly-once.
- The broker is disposable. A lost queue is repaired by moving `published` rows with no outcome back to `pending` after 60 minutes.
- Payloads on the broker stay free of contact fields, because the outbox row is an identifier and the worker reads the database.

## Alternatives

Change data capture was the serious alternative. It removes the relay and publishes every committed row. We would still need a relay-shaped consumer to decide which row changes are CRM upserts, and we would operate a connector, a schema registry or its absence, and a lag that can fall behind the WAL slot until the slot threatens the primary. At 500,000 mutations a day (assumption A2 times A1) the WAL volume does not justify that operational surface. CDC becomes attractive if some other system needs a general feed of our tables. Nothing in the MVP does.

Writing to the broker before the database commit was rejected because a crash between the two loses or double-sends with no row to repair from.
