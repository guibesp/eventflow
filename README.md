# EventFlow

[Public repository](https://github.com/guibesp/eventflow) · [MIT](LICENSE)

Durable asynchronous commerce events with explicit delivery, idempotency and recovery
semantics. An expired message lease can cause redelivery after a successful business
commit. EventFlow records the event identity, state transition and outbox row in one
SQLite transaction, so that repeated delivery does not repeat those local effects.

The executable local runtime uses Python, SQL and SQLite. An optional adapter has
been tested against the **official Pub/Sub emulator**. Cloud Run, Firestore and
BigQuery are an explicitly separate [GCP reference](docs/gcp-reference.md); no cloud
deployment, credentials or cloud resource creation is required or claimed.

## Run locally

Python 3.12 or newer:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -c constraints.txt -e '.[dev]'
.\.venv\Scripts\eventflow.exe demo --workspace workspace/my-demo
```

On Linux/macOS, activate with `source .venv/bin/activate`, install with the same pip
arguments, and use `eventflow` directly. Always choose a new demo directory; existing
evidence is preserved. The demo generates thirteen synthetic scenarios, one durable
database per scenario, and a measured static package in `workspace/my-demo/public/`.

Individual producer and consumer processes:

```console
eventflow generate --scenario duplicate --output events.json
eventflow produce --input events.json --database workspace/events.sqlite
eventflow consume --database workspace/events.sqlite
eventflow report --database workspace/events.sqlite
```

The consumer drains available work with bounded retries; it is not an always-running
cloud service. Producing and consuming are independent operations, and the inbox
survives process restarts. CLI errors exit 2; expected DLQ cases remain observable in
reports rather than being confused with runtime exceptions.

## What is implemented

| Concern | Behavior |
| --- | --- |
| Event contracts | Strict JSON schemas v1/v2, UUID identities, explicit origin/receipt times and entity sequence |
| Business events | Customer registration, order creation, payment, shipment, delivery and cancellation |
| Durable ingestion | Async producer/consumer orchestration, SQLite inbox and exclusive delivery claims |
| Idempotency | Immutable event ID/content ledger; changed content with a reused ID is quarantined |
| Ordering | Per-entity sequence and valid state transitions; gaps/dependencies retry |
| Late events | Measured against envelope receipt time; valid sequence still applies |
| Retry | Persisted exponential backoff, cap, attempt limit and due time |
| DLQ/replay | Permanent/exhausted failures retained; explicit reason-matched redrive, at most three rounds |
| Recovery | Lease expiration after abrupt termination, including commit-before-ack crash |
| Reconciliation | Transport partition, ack-to-ledger identity, ledger-to-outbox and unsettled work |
| Evidence | Structured logs, SQL-derived metrics and atomic static editorial export |

Delivery is **at least once**. Idempotency covers effects committed in the local
SQLite transaction; it is not an end-to-end exactly-once promise. The outbox is
persisted for a future sink worker, but no BigQuery writer is implemented. The
emulator bridge acknowledges Pub/Sub after a durable local inbox insert; the local
consumer separately acknowledges after its domain transaction commits.

## Verify failure recovery

The demo covers duplicates, out-of-order and late events, malformed payloads,
unsupported schemas, temporary and permanent failures, DLQ, recovery, replay,
cancellation and schema v2. Fault injection is explicit runner configuration and
does not change production-like event payloads.

```console
python -m pytest -q
python -m ruff check .
python -m ruff format --check .
```

The integration suite includes an actual subprocess exit **17** after the effect
commit and before ack, then restarts consumption and verifies single effects.
See [validation evidence](docs/validation.md), [operations](docs/operations.md),
[contracts](docs/contracts.md) and [limitations](docs/limitations.md).

## Official Pub/Sub emulator

Port `127.0.0.1:18085` must be available. The Compose project is `guibesp-eventflow`;
the emulator is pinned to an image digest, limited to one CPU and 512 MB, with a
256 MB Java heap. No other project's containers or volumes are referenced.

```console
docker compose up -d pubsub
python -m eventflow.emulator --endpoint http://127.0.0.1:18085 --workspace workspace/emulator-demo
docker compose down
```

Wait for the emulator to be ready before running the smoke command. It creates and
cleans up local topic/subscription names, publishes six deliveries, ingests them
durably, acknowledges them and verifies five unique effects and one duplicate.
The adapter refuses cloud endpoints, credentials in URLs, proxies and redirects.
Emulator testing does not validate IAM, production availability or a deployed service.

Optional installed-package container demo, without network:

```console
docker build -t guibesp-eventflow:local .
docker run --rm --network none --cpus 1 --memory 512m guibesp-eventflow:local
```

The container prints real reports; its unmounted demo files disappear on removal.
Use the normal local command for persistent inspectable evidence.

## Architecture, integration and publication

[Architecture and ADRs](docs/architecture.md) explain the two acknowledgement
boundaries, state machine, transaction scope and deferred cloud components.
The GitHub Actions matrix validates Python 3.12/3.14 on Linux and archives measured
demo outputs. Emulator and container smoke evidence is separately recorded.

`evidence/public/` contains a validated proposal under the shared editorial contract
0.1: metadata, metrics with measurement methods, case study and aggregate evidence.
The site need not access a database or runtime. Consumer acceptance remains pending;
no files are copied into the website or other projects.

Software is [MIT](LICENSE); original synthetic data is [CC0-1.0](DATA_LICENSE.md).
Public pushes preserve personal authorship and real history. Before every push,
review the diff and run `python scripts/pre_push_check.py`; it checks reachable
commit identities, common credential patterns and private paths without printing
matched values. It complements manual review; it is not exhaustive secret detection.
