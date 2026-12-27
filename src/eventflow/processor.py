"""Atomic local effects; transport acknowledgement deliberately happens elsewhere."""

import json
from datetime import datetime
from pathlib import Path

from eventflow.contracts import canonical_hash, validate
from eventflow.storage import connection


class TransientFailure(Exception):
    pass


class PermanentFailure(Exception):
    pass


def apply(database: Path, delivery: dict, now: float, late_after: float) -> str:
    event = validate(json.loads(delivery["body"]))
    fingerprint = canonical_hash(event)
    with connection(database) as con:
        con.execute("BEGIN IMMEDIATE")
        seen = con.execute(
            "SELECT canonical_hash FROM processed_events WHERE event_id=?", (event["event_id"],)
        ).fetchone()
        if seen:
            if seen[0] != fingerprint:
                raise PermanentFailure("event_id_content_conflict")
            con.execute(
                "UPDATE attempts SET outcome='duplicate' WHERE id=?", (delivery["attempt_id"],)
            )
            con.commit()
            return "duplicate"
        entity, kind, sequence = event["entity_id"], event["event_type"], event["sequence"]
        payload = event["payload"]
        if kind == "customer.registered":
            if sequence != 1 or payload["customer_id"] != entity:
                raise PermanentFailure("customer_contract_conflict")
            if con.execute("SELECT 1 FROM customers WHERE customer_id=?", (entity,)).fetchone():
                raise PermanentFailure("customer_already_registered")
            con.execute("INSERT INTO customers VALUES(?,?)", (entity, 1))
        else:
            order = con.execute("SELECT * FROM orders WHERE order_id=?", (entity,)).fetchone()
            if not order:
                if kind != "order.created":
                    raise TransientFailure("missing_order_dependency")
                if sequence != 1:
                    raise PermanentFailure("invalid_initial_sequence")
                if not con.execute(
                    "SELECT 1 FROM customers WHERE customer_id=?", (payload["customer_id"],)
                ).fetchone():
                    raise TransientFailure("missing_customer_dependency")
                con.execute(
                    "INSERT INTO orders VALUES(?,?,?,?,?)",
                    (entity, payload["customer_id"], "created", 1, payload["amount_cents"]),
                )
            else:
                if sequence > order["version"] + 1:
                    raise TransientFailure("sequence_gap")
                if sequence <= order["version"]:
                    raise PermanentFailure("sequence_conflict")
                allowed = {
                    "payment.approved": ({"created"}, "paid"),
                    "order.shipped": ({"paid"}, "shipped"),
                    "order.delivered": ({"shipped"}, "delivered"),
                    "order.cancelled": ({"created", "paid"}, "cancelled"),
                }
                previous, state = allowed.get(kind, (set(), ""))
                if order["status"] not in previous:
                    raise PermanentFailure("invalid_state_transition")
                con.execute(
                    "UPDATE orders SET status=?,version=? WHERE order_id=?",
                    (state, sequence, entity),
                )
        occurred = datetime.fromisoformat(event["occurred_at"].replace("Z", "+00:00")).timestamp()
        received = datetime.fromisoformat(event["received_at"].replace("Z", "+00:00")).timestamp()
        late = int(received - occurred > late_after)
        con.execute(
            "INSERT INTO processed_events VALUES(?,?,?,?,?,?,?,?,?)",
            (
                event["event_id"],
                fingerprint,
                kind,
                entity,
                sequence,
                event["occurred_at"],
                event["received_at"],
                now,
                late,
            ),
        )
        con.execute("INSERT INTO outbox VALUES(?,?,?)", (event["event_id"], json.dumps(event), now))
        con.execute("UPDATE attempts SET outcome='applied' WHERE id=?", (delivery["attempt_id"],))
        con.commit()
        return "applied"
