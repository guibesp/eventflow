# Validation evidence

Local environment: Windows, Python 3.14.6, jsonschema 4.25.1, pytest 9.0.2 and Ruff
0.15.0. Dependency versions are constrained; the Docker package also ran on Python 3.12.

- **101 tests passed in 12.05 seconds** in the integrated local suite.
- Ruff lint/format and pip dependency consistency passed.
- Tests cover strict schemas/timezones, replay conflicts, ordered business transitions,
  transient backoff/due times, retry exhaustion, DLQ/redrive limit, stale ack fencing,
  rollback on outbox failure, late data and actual subprocess interruption/restart.
- Public export validation rejects unresolved work, broken reconciliation, escaping
  references, invalid editorial types/times and nonfinite metrics.
- Docker build succeeded; the installed package executed all thirteen scenarios
  without network, under one CPU/512 MB. The non-root container was removed afterward.

## Measured local scenarios

Input seed 42 and envelope reference `2026-12-27T12:00:00Z` reproduce synthetic input.
Actual receipt/claim times and retry scheduling are measured during execution, so
attempt counts may vary with process scheduling. No throughput benchmark is claimed.

| Scenario | Deliveries | Unique effects | Selected evidence |
| --- | --- | --- | --- |
| normal | 5 | 5 | Order delivered at version 4 |
| duplicate | 6 | 5 | One duplicate; five outbox rows |
| out_of_order | 5 | 5 | Three retry outcomes in this execution |
| temporary_failure | 5 | 5 | Six retry outcomes, including dependent events |
| recovery | 5 | 5 | Six attempts; duplicate after effect commit before ack |
| replay | 10 | 5 | Three historical dead-letter outcomes, controlled replay, five duplicate outcomes |

The full thirteen scenarios received **68 deliveries** across independent databases.
Every final scenario has zero unsettled deliveries, balanced ledger/outbox and no
acknowledged event without its committed identity. Expected invalid contracts and
permanent failures remain in DLQ rather than being disguised as successful events.
[Aggregate evidence](../evidence/public/evidence.json) includes every scenario.

## Official emulator smoke

The official Google emulator image was run using the digest in compose.yaml on
loopback port 18085, limited to one CPU/512 MB/JVM256 MB. The real publish/pull/ack
test produced **6 published and acknowledged deliveries, 5 unique effects, 1 duplicate,
5 outbox rows and zero unsettled deliveries**. Topic/subscription were cleaned up;
only the EventFlow emulator container and network were then removed.

[Emulator evidence](../evidence/emulator-evidence.json) records this measured result.
The bridge acknowledges only after durable local inbox insertion. It does not claim
atomicity between Pub/Sub and SQLite, Firestore transactions, BigQuery export or IAM.
Other projects' containers were preserved. No cloud deployment occurred.

Remote CI evidence is recorded in PROGRESS.md once the published workflow completes.
