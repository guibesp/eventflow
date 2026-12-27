"""Aggregate evidence reconciles transport state separately from committed effects."""

import json
import math
import re
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from eventflow.contracts import ContractError, canonical_hash, parse_timestamp, validate
from eventflow.storage import connection


def report(database: Path) -> dict:
    with connection(database) as con:
        con.execute("BEGIN")
        counts = {
            name: con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
            for name in ("deliveries", "processed_events", "attempts", "outbox")
        }
        statuses = {
            r[0]: r[1]
            for r in con.execute("SELECT status,count(*) FROM deliveries GROUP BY status")
        }
        outcomes = {
            r[0]: r[1]
            for r in con.execute("SELECT outcome,count(*) FROM attempts GROUP BY outcome")
        }
        late = con.execute("SELECT coalesce(sum(late),0) FROM processed_events").fetchone()[0]
        orders = [
            dict(row)
            for row in con.execute(
                "SELECT status,version,count(*) count FROM orders GROUP BY status,version"
            )
        ]
        dlq = [
            dict(row)
            for row in con.execute(
                "SELECT delivery_id,reason,replayed_at FROM dlq ORDER BY delivery_id"
            )
        ]
        missing = con.execute("""SELECT count(*) FROM processed_events e
            LEFT JOIN outbox o ON e.event_id=o.event_id WHERE o.event_id IS NULL""").fetchone()[0]
        ledger = {
            r[0]: r[1] for r in con.execute("SELECT event_id,canonical_hash FROM processed_events")
        }
        acknowledged_without_effect = 0
        valid_received = set()
        invalid_deliveries = 0
        for delivery in con.execute("SELECT body,status FROM deliveries"):
            try:
                event = validate(json.loads(delivery["body"]))
            except ContractError:
                invalid_deliveries += 1
                acknowledged_without_effect += delivery["status"] == "acked"
                continue
            identity = (event["event_id"], canonical_hash(event))
            valid_received.add(identity)
            if delivery["status"] == "acked" and ledger.get(identity[0]) != identity[1]:
                acknowledged_without_effect += 1
        orphan_effects = len(set(ledger.items()) - valid_received)
    partition = sum(statuses.values()) == counts["deliveries"]
    return {
        "measured_at": datetime.now(UTC).isoformat(),
        "received": counts["deliveries"],
        "processed_unique": counts["processed_events"],
        "outbox_rows": counts["outbox"],
        "delivery_attempts": counts["attempts"],
        "statuses": statuses,
        "attempt_outcomes": outcomes,
        "late_events": late,
        "orders": orders,
        "dlq": dlq,
        "unique_valid_received": len(valid_received),
        "invalid_contract_deliveries": invalid_deliveries,
        "reconciliation": {
            "transport_partition_balanced": partition,
            "acknowledged_without_effect": acknowledged_without_effect,
            "effects_without_received_event": orphan_effects,
            "ledger_outbox_balanced": missing == 0
            and counts["outbox"] == counts["processed_events"],
            "unsettled_deliveries": statuses.get("pending", 0) + statuses.get("leased", 0),
        },
    }


def validate_snapshot(snapshot: dict, directory: Path) -> None:
    strings = ("schema_version", "id", "title", "summary", "status", "updated_at", "case_study")
    if any(not isinstance(snapshot.get(k), str) or not snapshot[k].strip() for k in strings):
        raise ValueError("Editorial fields must be nonempty strings")
    if snapshot["schema_version"] != "0.1" or not re.fullmatch(
        r"[a-z0-9]+(?:-[a-z0-9]+)*", snapshot["id"]
    ):
        raise ValueError("Invalid editorial version or slug")
    if snapshot["status"] not in {"planned", "in-progress", "completed"}:
        raise ValueError("Invalid editorial status")
    if not snapshot["updated_at"].endswith(("Z", "+00:00")):
        raise ValueError("Editorial time must be UTC")
    parse_timestamp(snapshot["updated_at"])
    path = Path(snapshot["case_study"])
    if (
        path.is_absolute()
        or ".." in path.parts
        or "\\" in snapshot["case_study"]
        or not (directory / path).resolve().is_relative_to(directory.resolve())
        or not (directory / path).is_file()
    ):
        raise ValueError("Editorial reference must resolve inside package")
    if not isinstance(snapshot.get("tags"), list) or any(
        not isinstance(t, str) for t in snapshot["tags"]
    ):
        raise ValueError("Invalid technology tags")
    source = snapshot.get("source")
    if not isinstance(source, dict) or any(
        not isinstance(source.get(k), str) or not source[k] for k in ("name", "url", "license")
    ):
        raise ValueError("Source must declare provenance")
    metrics = snapshot.get("metrics", [])
    if not isinstance(metrics, list):
        raise ValueError("Metrics must be an array")
    for metric in metrics:
        if (
            not isinstance(metric, dict)
            or set(metric) != {"name", "value", "unit", "measured_at", "method"}
            or isinstance(metric["value"], bool)
            or not isinstance(metric["value"], (int, float))
            or not math.isfinite(metric["value"])
        ):
            raise ValueError("Metrics require finite numeric values and provenance")
        if any(not isinstance(metric[k], str) or not metric[k] for k in ("name", "unit", "method")):
            raise ValueError("Invalid metric metadata")
        if not isinstance(metric["measured_at"], str) or not metric["measured_at"].endswith(
            ("Z", "+00:00")
        ):
            raise ValueError("Metric time must be UTC")
        parse_timestamp(metric["measured_at"])


def export_evidence(reports: dict, output: Path) -> None:
    if output.exists():
        raise FileExistsError("Export requires a new directory")
    if not reports or any(
        r["reconciliation"]["unsettled_deliveries"] != 0
        or r["reconciliation"]["acknowledged_without_effect"] != 0
        or r["reconciliation"]["effects_without_received_event"] != 0
        or not r["reconciliation"]["ledger_outbox_balanced"]
        or not r["reconciliation"]["transport_partition_balanced"]
        for r in reports.values()
    ):
        raise ValueError("Completed evidence requires settled, reconciled scenarios")
    output.parent.mkdir(parents=True, exist_ok=True)
    measured = max(r["measured_at"] for r in reports.values())
    metrics = []
    for name, method in (
        ("received", "SQL count of durable delivery envelopes"),
        ("processed_unique", "SQL count of committed idempotency ledger entries"),
        ("delivery_attempts", "SQL count of durable delivery lease claims"),
        ("late_events", "SQL count of ledger rows flagged late using envelope event/receipt time"),
    ):
        metrics.append(
            {
                "name": name,
                "value": sum(r[name] for r in reports.values()),
                "unit": "deliveries"
                if name == "received"
                else "attempts"
                if name == "delivery_attempts"
                else "events",
                "measured_at": measured,
                "method": method + "; sum across independent synthetic scenarios",
            }
        )
    snapshot = {
        "schema_version": "0.1",
        "id": "eventflow",
        "title": "EventFlow",
        "summary": "Durable delivery, idempotent local effects and measured recovery scenarios.",
        "status": "completed",
        "updated_at": measured,
        "tags": ["Python", "SQL", "SQLite"],
        "source": {
            "name": "Original seeded synthetic commerce events",
            "license": "CC0-1.0",
            "url": "https://creativecommons.org/publicdomain/zero/1.0/",
        },
        "case_study": "case-study.md",
        "repository_url": "https://github.com/guibesp/eventflow",
        "metrics": metrics,
    }
    stage = Path(tempfile.mkdtemp(prefix=".eventflow-export-", dir=output.parent))
    try:
        (stage / "snapshot.json").write_text(
            json.dumps(snapshot, indent=2) + "\n", encoding="utf-8"
        )
        (stage / "evidence.json").write_text(json.dumps(reports, indent=2) + "\n", encoding="utf-8")
        (stage / "case-study.md").write_text(
            "# EventFlow\n\nMeasured local synthetic scenarios. SQLite is a local broker, "
            "not a Pub/Sub emulator. Delivery can repeat after a committed effect; the ledger "
            "prevents duplicate local state and outbox effects. "
            "GCP remains a reference architecture.\n"
            "\nShared editorial contract 0.1 awaits consumer acceptance.\n",
            encoding="utf-8",
        )
        validate_snapshot(snapshot, stage)
        stage.rename(output)
    finally:
        if stage.exists():
            import shutil

            shutil.rmtree(stage)
