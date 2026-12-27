# Local operations and recovery

Run these commands from the EventFlow repository root after following the README's
virtual-environment installation instructions. The `eventflow` command must resolve
to that environment. Runtime work is local; none of these application commands
creates cloud resources.

## Generate, enqueue and consume

```console
python -c "from pathlib import Path; Path('workspace').mkdir(exist_ok=True)"
eventflow generate --scenario normal --output workspace/normal.json
eventflow produce --input workspace/normal.json --database workspace/local.sqlite
eventflow consume --database workspace/local.sqlite
eventflow report --database workspace/local.sqlite
```

`generate` refuses to overwrite its output file. The default reference instant is
`2026-12-27T12:00:00Z`; use `--reference` with an explicit UTC offset to change it.
`produce` accepts a JSON array and commits each delivery independently. A failed
producer invocation can therefore leave an accepted prefix; retrying the input may
enqueue it again. Duplicate delivery is expected and consumer effects remain
idempotent by event ID plus canonical content.

The consumer validates the event contract, enforces entity sequencing, commits
ledger/state/outbox effects and only then acknowledges its local delivery. Running
`produce` and `consume` again against the same input demonstrates repeated delivery
without another state or outbox effect for an identical event. Reusing the same
event ID with changed business content is a permanent conflict.

Commands emit JSON results and structured consumer logs. Exit code 0 means the
command completed; a settled report can still contain expected dead letters.
Exit code 2 indicates a command/configuration/operational error. Inspect the report
instead of interpreting exit code 0 as proof that every business event succeeded.

## Complete reproducible demonstration

```console
eventflow demo --workspace workspace/reproduce
```

Choose a new directory for every demo. The command writes thirteen independent
scenario databases, their generated JSON inputs, `results.json` and a static
`public/` package. The demo covers normal processing, duplicates, out-of-order and
late events, invalid payload/schema, temporary/permanent failure, DLQ, interruption
recovery, replay, cancellation and schema version 2.

Temporary and permanent consumer faults are explicit local `FaultPlan` injections,
not fields smuggled into the event payload. The demo uses short timing settings
(0.01-second base delay, 0.04-second cap, 0.05-second lease) to exercise waiting and
recovery quickly. These are different from the defaults used by ordinary consume.

## Retry, ordering and late arrival

| Setting | Default | Behavior |
| --- | --- | --- |
| Maximum attempts | 5 | A transient failure at the limit is dead-lettered |
| Base retry delay | 0.1 seconds | Multiplied by powers of two for successive failures |
| Maximum retry delay | 2 seconds | Caps the calculated delay |
| Delivery lease | 30 seconds | Expired unfinished work can be claimed again |
| Late-event threshold | 3,600 seconds | Strictly greater envelope receipt-origin difference is late |

Backoff starts when the failed attempt finishes and persists its due time. There is
no jitter. Missing customers/orders or sequence gaps are retryable prerequisites;
an incompatible schema, conflicting ID or invalid state transition is permanent.
Lateness alone does not discard an event. The policy compares the event envelope's
`received_at` and `occurred_at`; the broker's actual enqueue timestamp is separate
and is not presented as a cloud latency measurement.

`Settings` exposes timing/attempt configuration to Python callers. The CLI exposes
`--lease-seconds` for consume; it does not expose every Python setting as a flag.
The drain loop has a 30-second default deadline. A deadline error preserves pending
or leased deliveries for a later consume invocation; it does not delete them.

## Controlled dead-letter replay

Read the current report and investigate the reason before requesting replay. Use
the actual delivery ID and exact current reason from its `dlq` records:

```console
eventflow replay --database workspace/incident.sqlite --delivery-id 3 --expected-reason sequence_gap
eventflow consume --database workspace/incident.sqlite
eventflow report --database workspace/incident.sqlite
```

The ID and reason above illustrate the command shape; they must match the incident
database being operated. Replay accepts only a currently dead delivery with the
matching reason and fewer than three completed redrive rounds. It resets that
round's attempt counter, retains prior attempts and records when replay was requested.
It reuses the immutable body rather than bypassing validation or altering history.

A genuinely invalid immutable event remains invalid. Correct its upstream contract
and publish a new event; do not edit the audit tables to manufacture a successful
history. Historical DLQ records can remain after a successful replay, so use current
delivery status to distinguish active dead letters from replay history.

## Verify abrupt-process recovery

Use a new database and a generated normal input, then intentionally terminate after
the first committed effect:

```console
eventflow produce --input workspace/normal.json --database workspace/recovery.sqlite
eventflow consume --database workspace/recovery.sqlite --lease-seconds 0.2 --crash-after-commit
eventflow consume --database workspace/recovery.sqlite
eventflow report --database workspace/recovery.sqlite
```

The fault-injection command exits the process with code **17** via `os._exit`.
The next consumer waits for the existing lease to expire, redelivers that work,
recognizes its committed ledger entry and avoids another effect. This subprocess
path is covered by the automated recovery test; the demo also exercises an
exception-based interruption at the same commit/ack boundary.

## Optional official Pub/Sub emulator

The default demo needs no container or port. For the optional transport smoke,
verify that local port 18085 is free and Docker is available, then run:

```console
docker compose up -d pubsub
python -m eventflow.emulator --endpoint http://127.0.0.1:18085 --workspace workspace/emulator-reproduce
docker compose stop pubsub
```

Run `stop` only from this repository's Compose project. Do not stop containers by
global name or operate another project's Compose stack. The profile pins the
official image digest, uses the `guibesp-eventflow` namespace, publishes only
`127.0.0.1:18085`, and bounds the emulator to one CPU, 512 MB RAM and a 256 MB JVM heap.
The first run may need to download its image. Allow the emulator to become ready
before starting the smoke; connection errors do not trigger a cloud fallback.

The smoke creates unique topic/subscription names in fake project `eventflow-local`,
publishes six deliveries and writes `emulator-evidence.json` beside its SQLite inbox.
The verified run produced five unique events, one duplicate, five outbox rows and
no pending work. External ack follows the inbox commit; local domain ack follows
the effect transaction. This proves the tested local bridge, not a cloud deployment.

## Read reconciliation correctly

`received` counts durable delivery envelopes, while `processed_unique` counts
logical event effects. Attempt counts include retries and redelivery; they are not
extra logical events. Inspect active delivery statuses, attempt outcomes and DLQ
history alongside reconciliation:

- Every delivery is partitioned into pending, leased, acknowledged or dead.
- Every acknowledged delivery must match a committed ledger identity.
- Every ledger event must have an observed received identity and an outbox row.
- Pending plus leased deliveries are unsettled work and must remain visible.

Preserve the closed SQLite database, generated inputs and evidence before local
maintenance. The application has no automatic retention, schema migration, online
backup or audit-history editing command.
