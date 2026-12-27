from datetime import UTC, datetime

import pytest

from eventflow.contracts import ContractError, validate
from eventflow.synthetic import SCENARIOS, build_scenario

REFERENCE = datetime(2026, 12, 27, 12, tzinfo=UTC)


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_seeded_scenarios_are_reproducible(scenario):
    assert build_scenario(scenario, REFERENCE) == build_scenario(scenario, REFERENCE)
    assert build_scenario(scenario, REFERENCE, seed=7) != build_scenario(scenario, REFERENCE)


def test_normal_lifecycle_uses_distinct_event_identifiers_and_order_sequences():
    events = build_scenario("normal", REFERENCE)
    assert len({event["event_id"] for event in events}) == 5
    assert [event["sequence"] for event in events[1:]] == [1, 2, 3, 4]
    assert len({event["entity_id"] for event in events[1:]}) == 1
    assert events[0]["entity_id"] == events[1]["payload"]["customer_id"]


def test_duplicate_has_same_immutable_content_but_distinct_receive_time():
    events = build_scenario("duplicate", REFERENCE)
    assert len(events) == 6
    assert events[2]["event_id"] == events[3]["event_id"]
    assert events[2]["received_at"] != events[3]["received_at"]


def test_out_of_order_late_and_cancellation_are_explicit():
    events = build_scenario("out_of_order", REFERENCE)
    assert events[1]["event_type"] == "payment.approved"
    assert events[2]["event_type"] == "order.created"
    assert all(
        event["occurred_at"] == "2026-12-25T12:00:00+00:00"
        for event in build_scenario("late", REFERENCE)
    )
    assert build_scenario("cancellation", REFERENCE)[-1]["event_type"] == "order.cancelled"


@pytest.mark.parametrize("scenario", ["invalid_payload", "incompatible_schema", "dlq"])
def test_corrupt_scenarios_contain_real_contract_defects(scenario):
    rejected = 0
    for event in build_scenario(scenario, REFERENCE):
        try:
            validate(event)
        except ContractError:
            rejected += 1
    assert rejected == 1


def test_generator_rejects_unknown_scenario_and_naive_reference():
    with pytest.raises(ValueError):
        build_scenario("unknown", REFERENCE)
    with pytest.raises(ValueError):
        build_scenario("normal", datetime(2026, 12, 27, 12))
