from copy import deepcopy
from datetime import UTC, datetime, timedelta

import pytest

from eventflow.contracts import ContractError, canonical_hash, parse_timestamp, validate
from eventflow.synthetic import build_scenario

REFERENCE = datetime(2026, 12, 27, 12, tzinfo=UTC)


@pytest.mark.parametrize("scenario", ["normal", "schema_v2", "cancellation", "late"])
def test_supported_contracts_and_distinct_payloads(scenario):
    for event in build_scenario(scenario, REFERENCE):
        validated = validate(event)
        assert validated == event
        assert validated is not event
        assert validated["payload"] is not event["payload"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "not-a-uuid"),
        ("entity_id", ""),
        ("entity_id", " customer"),
        ("event_type", "order.unknown"),
        ("occurred_at", "2026-02-30T12:00:00Z"),
        ("received_at", "2026-12-27T12:00:00"),
        ("occurred_at", "2026-12-27"),
        ("received_at", "2026-12-27T12:00:00+00:60"),
        ("sequence", 0),
        ("sequence", True),
        ("sequence", "1"),
    ],
)
def test_invalid_envelope_has_safe_rejection(field, value):
    event = build_scenario("normal", REFERENCE)[1]
    event[field] = value
    with pytest.raises(ContractError) as rejected:
        validate(event)
    assert rejected.value.code == "invalid_event"
    assert str(rejected.value) == "invalid_event"


@pytest.mark.parametrize("version", [None, True, 1.0, "1", 0, 99])
def test_schema_versions_must_be_supported_integers(version):
    event = build_scenario("normal", REFERENCE)[0]
    event["schema_version"] = version
    with pytest.raises(ContractError, match="unsupported_schema"):
        validate(event)


@pytest.mark.parametrize("amount", [-1, 0, True, "100", float("nan"), 9007199254740992])
def test_order_amount_is_positive_bounded_integer(amount):
    event = build_scenario("normal", REFERENCE)[1]
    event["payload"]["amount_cents"] = amount
    with pytest.raises(ContractError):
        validate(event)


def test_v2_requires_explicit_correlation_and_v1_rejects_unknown_fields():
    event = build_scenario("schema_v2", REFERENCE)[0]
    event.pop("correlation_id")
    with pytest.raises(ContractError):
        validate(event)
    event = build_scenario("normal", REFERENCE)[0]
    event["debug"] = "unapproved"
    with pytest.raises(ContractError):
        validate(event)
    event.pop("debug")
    event["payload"]["debug"] = "unapproved"
    with pytest.raises(ContractError):
        validate(event)


def test_case_variant_uuid_cannot_bypass_event_identity():
    event = build_scenario("normal", REFERENCE)[0]
    event["event_id"] = event["event_id"].upper()
    with pytest.raises(ContractError):
        validate(event)


def test_customer_registration_entity_matches_payload_reference():
    event = build_scenario("normal", REFERENCE)[0]
    event["payload"]["customer_id"] = "different-customer"
    with pytest.raises(ContractError):
        validate(event)


def test_delivery_time_does_not_change_content_identity():
    event = build_scenario("normal", REFERENCE)[1]
    repeated = deepcopy(event)
    repeated["received_at"] = (REFERENCE + timedelta(hours=1)).isoformat()
    assert canonical_hash(event) == canonical_hash(repeated)
    repeated["payload"]["amount_cents"] += 1
    assert canonical_hash(event) != canonical_hash(repeated)


def test_canonical_fingerprint_is_independent_of_dictionary_key_order():
    event = build_scenario("normal", REFERENCE)[1]
    assert canonical_hash(event) == canonical_hash(dict(reversed(list(event.items()))))


def test_timestamp_offset_parsing_and_input_rejection():
    assert parse_timestamp("2026-12-27T09:00:00-03:00").astimezone(UTC) == REFERENCE
    with pytest.raises(ValueError):
        parse_timestamp("2026-12-27T12:00:00")
    with pytest.raises(ContractError):
        validate([])
