"""Reproducible fictional commerce lifecycles and explicitly injected data defects."""

from __future__ import annotations

import random
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

SCENARIOS = (
    "normal",
    "duplicate",
    "out_of_order",
    "late",
    "invalid_payload",
    "incompatible_schema",
    "temporary_failure",
    "permanent_failure",
    "dlq",
    "recovery",
    "replay",
    "cancellation",
    "schema_v2",
)


def build_scenario(name: str, reference: datetime, seed: int = 42) -> list[dict[str, Any]]:
    if name not in SCENARIOS:
        raise ValueError("unknown_scenario")
    if reference.tzinfo is None or reference.utcoffset() is None:
        raise ValueError("reference_requires_offset")
    reference = reference.astimezone(UTC)
    rng = random.Random(seed)

    def identifier() -> str:
        return str(UUID(int=rng.getrandbits(128), version=4))

    customer_id, order_id = identifier(), identifier()
    specs = [
        ("customer.registered", customer_id, 1, {"customer_id": customer_id}),
        ("order.created", order_id, 1, {"customer_id": customer_id, "amount_cents": 12990}),
        ("payment.approved", order_id, 2, {"payment_id": identifier()}),
        ("order.shipped", order_id, 3, {"shipment_id": identifier()}),
        ("order.delivered", order_id, 4, {"delivery_id": identifier()}),
    ]
    events = []
    for offset, (event_type, entity_id, sequence, payload) in enumerate(specs):
        events.append(
            {
                "event_id": identifier(),
                "entity_id": entity_id,
                "event_type": event_type,
                "schema_version": 1,
                "sequence": sequence,
                "occurred_at": (reference - timedelta(minutes=5 - offset)).isoformat(),
                "received_at": reference.isoformat(),
                "payload": payload,
            }
        )
    if name == "duplicate":
        repeated = deepcopy(events[2])
        repeated["received_at"] = (reference + timedelta(seconds=1)).isoformat()
        events.insert(3, repeated)
    elif name == "out_of_order":
        events[1], events[2] = events[2], events[1]
    elif name == "late":
        for event in events:
            event["occurred_at"] = (reference - timedelta(days=2)).isoformat()
    elif name == "invalid_payload":
        events[1]["payload"]["amount_cents"] = "not-an-integer"
    elif name == "incompatible_schema":
        events[1]["schema_version"] = 99
    elif name == "permanent_failure":
        events = events[:2] + [events[-1]]
        events[-1]["sequence"] = 2
    elif name == "dlq":
        invalid = deepcopy(events[1])
        invalid["event_id"] = identifier()
        invalid["entity_id"] = identifier()
        invalid["payload"]["amount_cents"] = -100
        events.append(invalid)
    elif name == "cancellation":
        events = events[:2] + [
            {
                **events[2],
                "event_type": "order.cancelled",
                "payload": {"reason": "synthetic_request"},
            }
        ]
    elif name == "schema_v2":
        correlation_id = identifier()
        for event in events:
            event["schema_version"] = 2
            event["correlation_id"] = correlation_id
    # Runtime-failure/recovery/replay scenarios use valid input; the runner injects
    # those faults at actual transaction/acknowledgement boundaries.
    return events
