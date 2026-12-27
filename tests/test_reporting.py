import asyncio
import json
from copy import deepcopy

import pytest

from eventflow.cli import REFERENCE
from eventflow.engine import drain, produce
from eventflow.reporting import export_evidence, report, validate_snapshot
from eventflow.storage import connection
from eventflow.synthetic import build_scenario


@pytest.fixture
def settled(tmp_path):
    database = tmp_path / "report.sqlite"
    asyncio.run(produce(database, build_scenario("normal", REFERENCE)))
    asyncio.run(drain(database))
    return database


def test_reconciliation_detects_missing_outbox_and_blocks_completed_export(settled, tmp_path):
    with connection(settled) as con:
        con.execute("DELETE FROM outbox WHERE event_id=(SELECT event_id FROM outbox LIMIT 1)")
    result = report(settled)
    assert not result["reconciliation"]["ledger_outbox_balanced"]
    with pytest.raises(ValueError):
        export_evidence({"broken": result}, tmp_path / "invalid")
    assert not (tmp_path / "invalid").exists()


def test_empty_export_does_not_leave_staging_directories(tmp_path):
    with pytest.raises(ValueError):
        export_evidence({}, tmp_path / "empty")
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "field,value",
    [
        ("case_study", "../escape.md"),
        ("title", 1),
        ("id", "Invalid Slug"),
        ("updated_at", "2026-12-27T00:00:00"),
        ("tags", "Python"),
        ("source", {}),
        ("metrics", {}),
    ],
)
def test_invalid_public_contract_fields_are_rejected(settled, tmp_path, field, value):
    output = tmp_path / "public"
    export_evidence({"normal": report(settled)}, output)
    snapshot = json.loads((output / "snapshot.json").read_text())
    snapshot[field] = value
    with pytest.raises(ValueError):
        validate_snapshot(snapshot, output)


@pytest.mark.parametrize("value", [True, float("nan"), float("inf")])
def test_metrics_require_finite_measurements(settled, tmp_path, value):
    output = tmp_path / "public"
    export_evidence({"normal": report(settled)}, output)
    snapshot = deepcopy(json.loads((output / "snapshot.json").read_text()))
    snapshot["metrics"][0]["value"] = value
    with pytest.raises(ValueError):
        validate_snapshot(snapshot, output)
