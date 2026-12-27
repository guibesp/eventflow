# EventFlow progress

## Authorization and boundaries

Explicit owner request authorizes implementation and public incremental pushes under
guibesp/eventflow. Preserve Data Sentinel and other projects. Software MIT, original
synthetic data CC0-1.0. No cloud provisioning, credentials, production data or site work.

## Milestones

- Shared planning updated with approved EventFlow and Data Lineage Explorer scopes;
  Explorer starts only after EventFlow is concluded. Shared draft contract 0.1 unchanged.
- Architecture: async Python orchestration and durable SQLite delivery leases,
  application ledger/state/outbox transactions followed by separate acknowledgement.
  This is a local alternative, not a Pub/Sub emulator or end-to-end exactly-once claim.
- Event schemas v1/v2 and 13 seeded scenarios implemented; 53 focused tests passed.
- Durable consumer, bounded retries/DLQ/redrive, idempotent effects, ledger/state/outbox,
  async producer and reports implemented. Actual process interruption test exits 17
  between commit/ack and recovers with a duplicate delivery but a single local effect.
- Integrated local validation: **101 tests passed in 12.05 seconds**, lint and format
  passed, pip check passed. Export now refuses unsettled/unreconciled reports and
  validates editorial metadata, paths, finite metrics and provenance.
- Official Pub/Sub emulator smoke passed at 127.0.0.1:18085: 6 published/acked,
  5 unique applied, 1 duplicate, 5 outbox rows, 0 backlog. Emulator image digest pinned;
  limits 1 CPU/512MB/JVM256MB. Only EventFlow container/network were stopped afterward.
- Docker package build and installed-package demo passed on Python 3.12 with network
  disabled, 1 CPU/512MB, all 13 scenarios settled. Container removed automatically.
- Remote GitHub Actions passed on Linux/Python 3.12 and 3.14 at commit 6172911:
  https://github.com/guibesp/eventflow/actions/runs/52160553233
- English README/contracts/ADRs/operations/GCP reference/limitations and measured
  evidence are complete. Final local demo received 68 deliveries across 13 scenarios;
  all reconciled. Public package in evidence/public; emulator evidence kept separately.
- EventFlow is complete and publicly reviewable. No cloud deployment occurred;
  editorial draft 0.1 acceptance remains pending. Data Lineage Explorer is next.
