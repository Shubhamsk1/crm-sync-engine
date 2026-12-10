# ADR 0004: Per-field three-way merge

- Status: accepted
- Date: 2026-12-10

## Context

A contact can change in HubSpot and in Salesforce in the same minute. The engine learns about the two edits in poll order, not in causal order.

Version vectors were the previous draft. HubSpot, Salesforce, and Pipedrive do not send them. Reconstructing "what the other side had seen" from our last push turns the CRM clock into the definition of concurrency, which is the failure a vector was supposed to avoid. Salesforce and Pipedrive usually expose a record-level modification time, so a per-field timestamp tie-break is not available unless the payload actually carries the changed fields.

Some fields have a real owner. Deal stage often belongs to Salesforce when email belongs to HubSpot.

## Decision

Each mapped field stores its canonical value and the last value we successfully synced, on `record_field_state`. A source that still equals the base is unchanged. A source that moved, while every other source still equals the base, wins. Both sides moved: the field's source-of-truth owner wins when one is configured and has written; otherwise the later `source_updated_at` wins; otherwise `source_priority`; otherwise the stored canonical value stays.

The comparison happens after the new observation is recorded, so a second edit from the same side before the push completes is "only this side differs" and wins again. `last_synced` and the target's observed value are written in the fenced completion transaction, from the CRM response when there is one. A dead-lettered push does not move the base. Echoes are per-field equality after `trim`, `lower_email`, or `e164_phone`, against canonical or the post-push observed value.

Deletes are not a merge. The MVP tombstones the local row and does not push a delete.

## Consequences

- The algorithm can be implemented with the fields the CRMs actually return.
- Concurrent edits to different fields both survive.
- A concurrent edit to the same field is explained by the policy, and the audit row records which rule fired.
- We store one field row per mapped field. At year 1 that is about 40,000,000 rows, sized in the capacity section.
- Clock skew can decide a true same-field conflict. It cannot invent a conflict when only one side moved.

## Alternatives

Record-level last-write-wins was rejected because a newer phone number would discard a newer email that shared the record timestamp.

Version vectors were rejected because the CRMs cannot supply them and the derivation collapsed back into clocks.

CRDTs were rejected because a merged string is not what a CRM user expects to see.
