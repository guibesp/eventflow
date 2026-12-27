import asyncio
import json
import subprocess
import sys
from pathlib import Path

from eventflow.cli import REFERENCE, demonstrate
from eventflow.engine import produce
from eventflow.reporting import export_evidence, report
from eventflow.synthetic import build_scenario


def invoke(*args):
    return subprocess.run(
        [sys.executable, "-m", "eventflow.cli", *map(str, args)],
        capture_output=True,
        text=True,
        check=False,
        timeout=20,
    )


def test_actual_process_exit_after_commit_recovers_without_duplicate_effects(tmp_path):
    database = tmp_path / "hard-crash.sqlite"
    asyncio.run(produce(database, build_scenario("normal", REFERENCE)))
    crashed = invoke(
        "consume", "--database", database, "--lease-seconds", "0.05", "--crash-after-commit"
    )
    assert crashed.returncode == 17
    intermediate = report(database)
    assert intermediate["processed_unique"] == intermediate["outbox_rows"] == 1
    assert intermediate["statuses"]["leased"] == 1
    recovered = invoke("consume", "--database", database, "--lease-seconds", "0.05")
    assert recovered.returncode == 0, recovered.stderr
    final = json.loads(recovered.stdout)
    assert final["processed_unique"] == final["outbox_rows"] == 5
    assert final["attempt_outcomes"]["duplicate"] == 1
    assert final["reconciliation"]["unsettled_deliveries"] == 0
    assert final["reconciliation"]["acknowledged_without_effect"] == 0


def test_real_demo_and_editorial_package(tmp_path):
    reports = asyncio.run(demonstrate(tmp_path / "demo"))
    assert len(reports) == 13
    assert reports["normal"]["orders"][0]["status"] == "delivered"
    assert reports["duplicate"]["processed_unique"] == 5
    assert reports["duplicate"]["received"] == 6
    assert reports["late"]["late_events"] == 5
    assert reports["replay"]["processed_unique"] == 5
    assert reports["replay"]["received"] == 10
    assert reports["recovery"]["attempt_outcomes"]["duplicate"] == 1
    assert all(r["reconciliation"]["unsettled_deliveries"] == 0 for r in reports.values())
    assert all(r["reconciliation"]["ledger_outbox_balanced"] for r in reports.values())
    snapshot = json.loads((tmp_path / "demo/public/snapshot.json").read_text())
    assert snapshot["schema_version"] == "0.1"
    assert (tmp_path / "demo/public" / snapshot["case_study"]).is_file()
    metrics = {m["name"]: m["value"] for m in snapshot["metrics"]}
    assert metrics["received"] == sum(r["received"] for r in reports.values())
    assert not any(Path(p).is_absolute() for p in [snapshot["case_study"]])
    import pytest

    with pytest.raises(FileExistsError):
        export_evidence(reports, tmp_path / "demo/public")
