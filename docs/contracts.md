# Event and state contracts

The grain is one immutable logical event per `event_id`; a transport delivery has
its own integer inbox ID. Multiple deliveries may refer to the same event. Customer
and order identities represent distinct aggregates. Identifiers are synthetic UUIDs.

The versioned JSON schemas are executable: [v1](../schemas/event-v1.json) and
[v2](../schemas/event-v2.json). Both require canonical UUID event IDs, entity ID,
event type, integer schema version, positive sequence, aware RFC3339 `occurred_at`
and `received_at`, and the event-specific payload. V2 additionally requires a
correlation UUID. Unsupported versions are rejected, not silently coerced.

| Event | Required payload | State effect |
| --- | --- | --- |
| customer.registered | customer_id matching entity_id | Register customer at sequence 1 |
| order.created | customer_id, positive integer amount_cents | Create order after customer exists |
| payment.approved | payment_id | created → paid |
| order.shipped | shipment_id | paid → shipped |
| order.delivered | delivery_id | shipped → delivered |
| order.cancelled | reason | created/paid → cancelled |

An order starts at sequence 1. Every following order event must equal the current
version plus one. A gap or missing parent is transient until the retry limit;
an obsolete/conflicting sequence or invalid transition is permanent. This is an
explicit fictional business contract, not a reconstruction of a corporate system.

The canonical hash includes all immutable event content except `received_at`.
Matching event ID/hash is a duplicate; reusing an ID with different content is a
conflict. Raw textual timestamp representations are not normalized for equivalence.
The ledger, business state, outbox insert and attempt outcome commit together.
An unknown storage/programming error leaves the lease unacknowledged for recovery.

The event envelope's receipt time is part of the synthetic input contract. The
broker independently records actual enqueue/claim times used for leases/backoff.
Late flags compare the two envelope timestamps using the configured threshold;
they do not measure a production ingestion SLA or use wall-clock test duration.

Completed editorial exports require settled transport and balanced reconciliation,
including no ack without matching effect and no effect without a received identity.
Expected DLQ events may remain rejected in a completed demonstration. Historical DLQ
records remain after replay; current queue state and historical incidents differ.
