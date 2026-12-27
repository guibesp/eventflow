# GCP reference architecture

This is a proposed deployment mapping, not a deployment report. EventFlow's default
runtime uses local Python and SQLite. No Cloud Run service, Pub/Sub topic, Firestore
database, BigQuery dataset, service account or cloud permission is created by that
local runtime. The project does not claim cloud benchmarks or cloud execution.

## Component boundaries

| Concern | Local implementation | Proposed GCP counterpart |
| --- | --- | --- |
| Event generation | Seeded Python producer | Application producer publishing to Pub/Sub |
| Durable delivery | SQLite queue with leases | Pub/Sub topic and subscription |
| Consumer execution | Python asynchronous runner | Authenticated Pub/Sub push handler on Cloud Run |
| State and idempotency | One SQL transaction for ledger, state and outbox | Firestore transaction across corresponding documents |
| Retry and dead letters | Persisted application retry/DLQ records | Pub/Sub retry/dead-letter policies plus domain failure records |
| Analytical evidence | Local persisted outbox and static reports | Separate outbox delivery to BigQuery |
| Portfolio presentation | Static editorial package | Same static package; no live cloud access required |

The counterpart column identifies design intent. It does not mean those SDKs,
connectors or cloud resources are implemented by the local code.

```mermaid
flowchart LR
    P[Application producer] --> B[Pub/Sub topic]
    B --> U[Push subscription]
    U --> C[Cloud Run consumer]
    C --> F[(Firestore: ledger + state + outbox)]
    C --> H[HTTP success after durable commit]
    U --> D[Dead-letter topic]
    F --> W[Separate outbox delivery worker]
    W --> Q[(BigQuery analytical events)]
    Q --> R[Reconciliation and public static export]
```

## Delivery is not the same as an idempotent effect

Pub/Sub normally allows repeated and unordered delivery. A subscriber therefore
must tolerate receiving an event again. Pub/Sub's optional exactly-once delivery
feature applies to pull subscriptions within its documented scope; push and export
subscriptions do not support it. This reference uses push and retains application
idempotency regardless of transport settings. [Subscription overview](https://docs.cloud.google.com/pubsub/docs/subscription-overview),
[exactly-once delivery](https://docs.cloud.google.com/pubsub/docs/exactly-once-delivery).

Pub/Sub push delivers an HTTP request; the endpoint acknowledges it with a success
response, while an unsuccessful response permits another delivery. Cloud Run has an
official integration pattern for authenticated Pub/Sub push. The proposed handler
must commit durable state before responding successfully, and tolerate a repeated
request if the commit succeeds but its response is lost. [Push subscriptions](https://docs.cloud.google.com/pubsub/docs/push),
[Cloud Run tutorial](https://docs.cloud.google.com/run/docs/tutorials/pubsub).

The local lease expiry and acknowledgement operations demonstrate that failure
window. They are not a claim to reproduce Pub/Sub's internal scheduling, ordering,
retry timing or acknowledgement implementation.

## Firestore transaction boundary

The proposed consumer reads the processed-event ledger and entity documents,
validates the transition, then writes the ledger, entity state and outbox entry in
one Firestore transaction. Firestore requires transaction reads before writes and
can run a transaction callback again after contention. Therefore, the callback
must not send notifications, publish another message or write to BigQuery directly.
[Firestore transactions](https://docs.cloud.google.com/firestore/native/docs/manage-data/transactions).

Document IDs can derive from the stable event ID and entity ID. The stored canonical
hash distinguishes an identical redelivery from conflicting reuse of an event ID.
The outbox carries the same stable event ID for downstream reconciliation. This is
a proposed application design, not a claim that Firestore deduplicates business
events automatically.

## BigQuery is a separate consistency boundary

Firestore and BigQuery do not become one transaction simply because both are GCP
services. A separate outbox worker would deliver analytical events and record its
progress. Its retry and reconciliation policy must explicitly handle a write that
succeeds when progress recording fails.

BigQuery's default Storage Write API stream uses at-least-once semantics.
Application-created streams can use offsets for idempotent writes within that
stream, but the application must maintain the offsets correctly. Neither option
establishes atomicity with the earlier Firestore transaction. An implementation
would need a durable stream/offset mapping or a staging-and-deduplication design,
followed by independent reconciliation. No such cloud writer is claimed here.
[Storage Write API streams](https://docs.cloud.google.com/bigquery/docs/write-api-grpc),
[offset handling](https://docs.cloud.google.com/bigquery/docs/write-api-best-practices).

## Official emulator evaluation

The official Pub/Sub emulator is an optional transport-integration environment;
it is not required for the default local demo. Google documents local publishing,
push/pull delivery, replay, retry and dead-letter support. It does not support IAM,
and its BigQuery subscriptions do not deliver data to BigQuery. Its documented
differences prevent treating an emulator run as production validation. [Pub/Sub emulator](https://docs.cloud.google.com/pubsub/docs/emulator).

Running that profile would require a locally available Google Cloud CLI and JDK,
or the official CLI container image. Use a fake local project ID, a free loopback
port and explicit emulator routing; no real cloud project or authentication is
needed for emulator resources. Do not start it on another project's port or assume
its session state replaces the application's durable history. The validation
report determines whether an emulator profile was actually executed.

The official Firestore emulator was also considered, but passing against it would
not demonstrate production transaction contention, index requirements or all
service limits. The SQL-backed local engine remains the default; a future Firestore
adapter would need dedicated contract and recovery tests. [Firestore emulator limitations](https://docs.cloud.google.com/firestore/native/docs/emulator).

Cloud Run and BigQuery are reference components here. Docker execution of the
local application would not constitute deployment to Cloud Run. A later cloud
implementation requires separate authorization, explicit cost limits and measured
validation of identity, concurrency, retention, recovery and analytical consistency.
