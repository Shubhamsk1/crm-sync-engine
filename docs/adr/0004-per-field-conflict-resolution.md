# ADR 0004: Per-field version vectors, with source-of-truth as a policy

- Status: accepted
- Date: 2026-12-10

## Context

A contact can change in HubSpot and in Salesforce during the same minute. The engine learns about the two edits in an order that depends on webhooks, not on the edits. A single `updated_at` on the record picks a winner for every field at once, so a newer phone number in Salesforce silently discards a newer email in HubSpot that happened to ride along on an older record timestamp.

Some fields have a real owner. Deal stage often belongs to Salesforce even when the contact's email belongs to HubSpot. A policy that cannot say so pushes the decision into a transform script, which this project has already listed as a non-goal.

## Decision

Each mapped field has its own version vector. Sites are `engine` and the connection UUID, not the provider name, so two orgs of the same CRM would be two writers. Comparison is dominance. A dominating write wins. A concurrent write uses a tie-break of source timestamp, then a configured source priority, then "keep the stored value" so a tie does not flap.

A field may instead set `conflict: source_of_truth` and name an owner. Non-owner writes are rejected, the vectors are still merged so the rejection is not retried forever, and a correction upsert is sent back to the non-owner. If the owner has never written, the other side is accepted as provisional so a record created in the non-owner CRM is not stuck.

Echoes of our own upserts are detected with the hash of the payload we pushed and are applied without fan-out.

The worked example is in the low-level design. This ADR records the choice, not the arithmetic.

## Consequences

- Concurrent edits to different fields both survive.
- The mapping document is the place a tenant says "stage is Salesforce's." Changing it is a versioned, audited activation.
- We store a row per field per record (`record_field_state`). At year 1 that is about 40,000,000 rows. That cost is accepted and sized in the capacity section.
- Clocks are only a tie-break. We do not pretend CRM clocks are synchronized.
- Operators can explain a rejected write. The audit row holds the value that lost. Bulk successful applies are not audited one by one (assumption A12). Rejections and tie-breaks are.

## Alternatives

Last-write-wins on a record-level `updated_at` is simpler and wrong for the two-field case above. It also treats a clock skew as a real edit. We keep timestamps in the tie-break, where a skew can only choose between edits the vector has already called concurrent.

CRDTs for strings and counters were rejected. Our fields are mostly scalars that a human set, and a merged string is not what a CRM user expects to see. The vector is a conflict detector, not a value merge.

A single source CRM for the whole object was rejected because the useful policy is per field, and the product requirement says so. Source-of-truth remains available as that per-field policy. It is not the global rule.
