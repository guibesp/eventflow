# Architecture and delivery semantics

EventFlow processes original synthetic e-commerce events into durable entity state.
Its primary execution path is a local Python application with an asynchronous
producer/consumer boundary and SQLite persistence. The local delivery queue is an
application component, not the Google Cloud Pub/Sub emulator.

```mermaid
flowchart LR
    G[Seeded synthetic producer] --> V[Versioned event envelope]
    V --> Q[(Durable local delivery queue)]
    Q --> L[Lease a due delivery]
    L --> C[Validate contract and classify]
    C --> T[Consumer SQL transaction]
    T --> I[(Processed-event ledger)]
    T --> S[(Entity state)]
    T --> O[(Analytical outbox)]
    T --> A[Acknowledge delivery after commit]
    C --> R[Bounded exponential retry]
    R --> Q
    C --> D[(Dead-letter records)]
    D --> P[Explicit controlled replay]
    P --> Q
    I --> E[Reconciliation and static evidence]
    Q --> E
    D --> E
    S --> E
```

The diagram identifies logical boundaries. Delivery bookkeeping and consumer
effects use distinct transactions even when they share one local database file.
This preserves the failure window between committing an effect and acknowledging
a delivery, instead of hiding that window inside one convenient transaction.

## ADR-001: executable reliability before managed infrastructure

**Context.** The project must demonstrate duplicate delivery, retries, ordering,
durable state and recovery without credentials, cloud resources or competing
long-running services on a shared development machine.

**Decision.** Use Python asynchronous orchestration and a durable SQLite queue for
the default local implementation. SQL transactions make the processing boundaries
inspectable and provide a compact environment for failure tests. JSON Schema
contracts keep wire-format validation separate from business state transitions.

**Alternatives.** An in-memory queue alone cannot demonstrate restart recovery.
A managed broker requires external infrastructure. The official Pub/Sub emulator
is useful for transport integration but does not replace domain idempotency tests.
Kafka adds an unrelated operational stack to this bounded workload and is omitted.

**Consequences.** This is a local alternative that exercises selected delivery
mechanics, not a behavioral reimplementation of Pub/Sub. It establishes no cloud
throughput, distributed availability or production compatibility claim. See
[GCP reference](gcp-reference.md) for a separate proposed deployment mapping.

## ADR-002: idempotent effects with at-least-once delivery

The transport can deliver the same logical event more than once. A stable
`event_id` identifies the event; a canonical content hash excludes receipt time,
which can change on redelivery. Reusing an ID with different business content is a
conflict, not a duplicate to silently accept.

Within one consumer transaction, processing checks the ledger and then either
recognizes a prior identical event or commits its ledger entry, entity transition
and analytical outbox record together. Acknowledgement follows that commit.
The guarantee is scoped to these transactional local effects. It is not
exactly-once end-to-end delivery, and an external side effect would require its own
idempotency mechanism or a transactional outbox consumer.

| Interruption boundary | Recovery consequence |
| --- | --- |
| Before durable enqueue | Producer must retry; delivery was not accepted |
| After enqueue, before consumer claim | Delivery remains available |
| After lease, before effect commit | Expired lease permits redelivery; no committed effect exists |
| During consumer transaction | Transaction rolls back; the lease still bounds recovery |
| After effect commit, before acknowledgement | Redelivery finds the ledger entry and avoids applying the effect again |
| After acknowledgement | Normal delivery processing is complete; history remains available |

Lease ownership must be checked when changing delivery state so that a stale worker
cannot acknowledge a newly claimed delivery. SQLite serializes write transactions;
this project does not use that property as evidence of distributed worker behavior.

## Time, ordering and failure policy

`occurred_at` records origin event time; `received_at` records receipt time. Late
arrival is observable and does not itself justify dropping an otherwise valid
event. Entity sequence and allowed state transitions determine whether an event
can be applied. A missing prerequisite can be retried; an invalid transition or
incompatible contract is classified separately.

Retries persist their due time and attempt history using bounded exponential
backoff. Waiting work is not repeatedly processed in a busy loop. Exhaustion leads
to a durable dead-letter record. Controlled replay preserves the original failure
history and returns work through the same validation and idempotency boundaries.
It does not bypass a schema or force an invalid business transition to succeed.

## Reconciliation and presentation boundary

Reconciliation must account for accepted deliveries, processed logical events,
duplicates, rejected/dead-lettered deliveries and work still pending. Delivery
attempts and logical events are different counting units; they must not be summed
as though they were interchangeable. An unresolved backlog is visible evidence,
not an implicit successful run.

The portfolio consumes generated static JSON and Markdown only, following the
shared draft integration contract 0.1. It has no database connection, runtime
credentials or dependency on a running consumer. Synthetic fixtures establish
reproducibility; evidence comes from actual runner execution and stored outcomes.
