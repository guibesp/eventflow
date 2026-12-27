import asyncio
import sqlite3
from copy import deepcopy
from datetime import UTC, datetime

import pytest

from eventflow.engine import CrashAfterCommit, FaultPlan, Settings, drain, process_once, produce
from eventflow.reporting import report
from eventflow.storage import connection, initialize, publish, replay
from eventflow.synthetic import build_scenario

REFERENCE = datetime(2026, 12, 27, 12, tzinfo=UTC)


@pytest.fixture
def database(tmp_path):
    path = tmp_path / "eventflow.sqlite"
    initialize(path)
    return path


def seed(database, events, now=100):
    return [publish(database, event, now) for event in events]


def scalar(database, sql):
    with connection(database) as con:
        return con.execute(sql).fetchone()[0]


def assert_settled(database):
    result = report(database)
    reconciliation = result["reconciliation"]
    assert reconciliation["transport_partition_balanced"]
    assert reconciliation["ledger_outbox_balanced"]
    assert reconciliation["unsettled_deliveries"] == 0
    assert reconciliation["acknowledged_without_effect"] == 0
    assert reconciliation["effects_without_received_event"] == 0
    return result


def test_async_normal_processing_persists_final_state_and_outbox(database):
    events = build_scenario("normal", REFERENCE)
    ids = asyncio.run(produce(database, events))
    asyncio.run(drain(database))
    result = assert_settled(database)
    assert len(set(ids)) == 5
    assert result["received"] == result["processed_unique"] == result["outbox_rows"] == 5
    assert result["statuses"] == {"acked": 5}
    assert result["orders"] == [{"status": "delivered", "version": 4, "count": 1}]


def test_repeated_event_with_new_receipt_does_not_repeat_effects(database):
    asyncio.run(produce(database, build_scenario("duplicate", REFERENCE)))
    asyncio.run(drain(database))
    result = assert_settled(database)
    assert result["received"] == 6
    assert result["processed_unique"] == result["outbox_rows"] == 5
    assert result["attempt_outcomes"] == {"applied": 5, "duplicate": 1}
    assert scalar(database, "SELECT count(*) FROM orders") == 1


def test_reused_event_id_with_changed_content_is_quarantined(database):
    events = build_scenario("normal", REFERENCE)
    conflicting = deepcopy(events[1])
    conflicting["payload"]["amount_cents"] += 1
    seed(database, [*events, conflicting])
    for _ in range(6):
        assert process_once(database, Settings(), now=100)
    result = assert_settled(database)
    assert result["statuses"] == {"acked": 5, "dead": 1}
    assert result["processed_unique"] == 5
    assert result["dlq"][0]["reason"] == "event_id_content_conflict"
    assert scalar(database, "SELECT amount_cents FROM orders") == 12990


def test_out_of_order_dependencies_retry_then_converge(database):
    asyncio.run(produce(database, build_scenario("out_of_order", REFERENCE)))
    asyncio.run(drain(database, Settings(base_delay=0.001, max_delay=0.01)))
    result = assert_settled(database)
    assert result["processed_unique"] == 5
    assert result["attempt_outcomes"]["retry"] >= 1
    assert result["statuses"] == {"acked": 5}
    assert result["orders"][0]["status"] == "delivered"


def test_late_events_are_applied_and_measured_without_reordering_by_timestamp(database):
    seed(database, build_scenario("late", REFERENCE))
    for _ in range(5):
        process_once(database, Settings(late_after=3600), now=100)
    result = assert_settled(database)
    assert result["late_events"] == result["processed_unique"] == 5
    assert result["orders"][0]["status"] == "delivered"


@pytest.mark.parametrize("shape", ["list", "null", "scalar", "list_id", "object_id"])
def test_invalid_envelopes_reach_dlq_even_with_fault_plan_enabled(database, shape):
    if shape in {"list_id", "object_id"}:
        event = build_scenario("normal", REFERENCE)[0]
        event["event_id"] = [] if shape == "list_id" else {}
    else:
        event = {"list": [], "null": None, "scalar": "invalid"}[shape]
    publish(database, event, 100)
    assert process_once(database, Settings(), FaultPlan(), now=100)
    result = assert_settled(database)
    assert result["statuses"] == {"dead": 1}
    assert result["processed_unique"] == result["outbox_rows"] == 0
    assert len(result["dlq"]) == 1


def test_transient_failure_persists_exponential_backoff_and_obeys_due_time(database):
    event = build_scenario("normal", REFERENCE)[0]
    seed(database, [event])
    faults = FaultPlan(transient_attempts={event["event_id"]: 2})
    settings = Settings(max_attempts=4, base_delay=2, max_delay=3)
    assert process_once(database, settings, faults, now=100)
    assert not process_once(database, settings, faults, now=101.999)
    assert process_once(database, settings, faults, now=102)
    assert not process_once(database, settings, faults, now=104.999)
    assert scalar(database, "SELECT count(*) FROM processed_events") == 0
    assert process_once(database, settings, faults, now=105)
    with connection(database) as con:
        attempts = con.execute("SELECT outcome,next_due FROM attempts ORDER BY id").fetchall()
    assert [tuple(row) for row in attempts] == [
        ("retry", 102.0),
        ("retry", 105.0),
        ("applied", None),
    ]
    assert assert_settled(database)["statuses"] == {"acked": 1}


def test_retry_exhaustion_and_controlled_replay_preserve_exactly_one_local_effect(database):
    event = build_scenario("normal", REFERENCE)[0]
    delivery_id = seed(database, [event])[0]
    settings = Settings(max_attempts=3, base_delay=2, max_delay=8)
    faults = FaultPlan(transient_attempts={event["event_id"]: 99})
    for now in (100, 102, 106):
        assert process_once(database, settings, faults, now=now)
    dead = assert_settled(database)
    assert dead["statuses"] == {"dead": 1}
    assert dead["attempt_outcomes"] == {"dead": 1, "retry": 2}
    assert dead["processed_unique"] == 0
    replay(database, delivery_id, "injected_temporary_failure", now=200)
    assert process_once(database, settings, now=200)
    publish(database, event, 201)
    assert process_once(database, settings, now=201)
    recovered = assert_settled(database)
    assert recovered["processed_unique"] == recovered["outbox_rows"] == 1
    assert recovered["statuses"] == {"acked": 2}
    assert recovered["dlq"][0]["replayed_at"] == 200
    with pytest.raises(ValueError):
        replay(database, delivery_id, "injected_temporary_failure", now=300)


def test_cancellation_is_valid_but_delivery_before_shipping_is_permanent(database):
    seed(database, build_scenario("cancellation", REFERENCE))
    for _ in range(3):
        process_once(database, Settings(), now=100)
    result = assert_settled(database)
    assert result["processed_unique"] == 3
    assert result["orders"] == [{"status": "cancelled", "version": 2, "count": 1}]


def test_permanent_transition_failure_retains_previous_order_state(database):
    seed(database, build_scenario("permanent_failure", REFERENCE))
    for _ in range(3):
        process_once(database, Settings(), now=100)
    result = assert_settled(database)
    assert result["statuses"] == {"acked": 2, "dead": 1}
    assert result["dlq"][0]["reason"] == "invalid_state_transition"
    assert result["orders"] == [{"status": "created", "version": 1, "count": 1}]


def test_crash_after_effect_commit_before_ack_redelivers_without_duplicate_effect(database):
    event = build_scenario("normal", REFERENCE)[0]
    seed(database, [event])
    settings = Settings(lease_seconds=10)
    with pytest.raises(CrashAfterCommit):
        process_once(database, settings, now=100, crash_after_commit=True)
    interrupted = report(database)
    assert interrupted["processed_unique"] == interrupted["outbox_rows"] == 1
    assert interrupted["statuses"] == {"leased": 1}
    assert interrupted["reconciliation"]["unsettled_deliveries"] == 1
    assert not process_once(database, settings, now=109.999)
    assert process_once(database, settings, now=110)
    recovered = assert_settled(database)
    assert recovered["received"] == recovered["processed_unique"] == recovered["outbox_rows"] == 1
    assert recovered["attempt_outcomes"] == {"applied": 1, "duplicate": 1}
    assert scalar(database, "SELECT count(*) FROM customers") == 1


def test_outbox_storage_error_rolls_back_ledger_and_business_state_then_recovers(database):
    event = build_scenario("normal", REFERENCE)[0]
    seed(database, [event])
    settings = Settings(lease_seconds=10)
    with connection(database) as con:
        con.execute("""CREATE TRIGGER fail_outbox BEFORE INSERT ON outbox
            BEGIN SELECT RAISE(ABORT, 'injected_outbox_failure'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        process_once(database, settings, now=100)
    for table in ("processed_events", "outbox", "customers"):
        assert scalar(database, f"SELECT count(*) FROM {table}") == 0
    with connection(database) as con:
        con.execute("DROP TRIGGER fail_outbox")
    assert process_once(database, settings, now=110)
    result = assert_settled(database)
    assert result["processed_unique"] == result["outbox_rows"] == 1


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_attempts": True},
        {"max_attempts": 1.5},
        {"max_attempts": 0},
        {"base_delay": True},
        {"base_delay": "slow"},
        {"lease_seconds": float("inf")},
        {"late_after": 0},
        {"base_delay": 3, "max_delay": 2},
    ],
)
def test_invalid_runtime_settings_are_rejected(kwargs):
    with pytest.raises(ValueError):
        Settings(**kwargs)
