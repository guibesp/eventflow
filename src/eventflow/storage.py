"""SQL persistence for transport, application state, deduplication and audit evidence."""

import json
import sqlite3
import uuid
from contextlib import contextmanager
from pathlib import Path

DDL = """
CREATE TABLE IF NOT EXISTS deliveries (
 id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL, received_at REAL NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','leased','acked','dead')),
 due_at REAL NOT NULL, lease_until REAL, lease_token TEXT, attempts INTEGER NOT NULL DEFAULT 0,
 replay_round INTEGER NOT NULL DEFAULT 0, ack_kind TEXT, reason TEXT
);
CREATE INDEX IF NOT EXISTS due_deliveries ON deliveries(status, due_at, lease_until);
CREATE TABLE IF NOT EXISTS attempts (
 id INTEGER PRIMARY KEY AUTOINCREMENT, delivery_id INTEGER NOT NULL REFERENCES deliveries(id),
 attempt_no INTEGER NOT NULL, replay_round INTEGER NOT NULL, started_at REAL NOT NULL,
 outcome TEXT NOT NULL DEFAULT 'claimed', reason TEXT, next_due REAL
);
CREATE TABLE IF NOT EXISTS processed_events (
 event_id TEXT PRIMARY KEY, canonical_hash TEXT NOT NULL, event_type TEXT NOT NULL,
 entity_id TEXT NOT NULL, sequence INTEGER NOT NULL, occurred_at TEXT NOT NULL,
 received_at TEXT NOT NULL, processed_at REAL NOT NULL, late INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS customers (customer_id TEXT PRIMARY KEY, version INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS orders (
 order_id TEXT PRIMARY KEY, customer_id TEXT NOT NULL REFERENCES customers(customer_id),
 status TEXT NOT NULL, version INTEGER NOT NULL, amount_cents INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox (
 event_id TEXT PRIMARY KEY REFERENCES processed_events(event_id), body TEXT NOT NULL,
 created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS dlq (
 delivery_id INTEGER PRIMARY KEY REFERENCES deliveries(id), reason TEXT NOT NULL,
 dead_at REAL NOT NULL, replayed_at REAL
);
"""


@contextmanager
def connection(database: Path):
    con = sqlite3.connect(database, timeout=10, isolation_level=None)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA foreign_keys=ON")
    con.execute("PRAGMA busy_timeout=10000")
    try:
        yield con
    finally:
        con.close()


def initialize(database: Path) -> None:
    database.parent.mkdir(parents=True, exist_ok=True)
    with connection(database) as con:
        con.execute("PRAGMA journal_mode=WAL")
        con.executescript(DDL)


def publish(database: Path, body: dict, now: float) -> int:
    with connection(database) as con:
        return con.execute(
            "INSERT INTO deliveries(body,received_at,due_at) VALUES(?,?,?)",
            (json.dumps(body, sort_keys=True, allow_nan=False), now, now),
        ).lastrowid


def claim(database: Path, now: float, lease_seconds: float) -> dict | None:
    with connection(database) as con:
        con.execute("BEGIN IMMEDIATE")
        row = con.execute(
            """SELECT * FROM deliveries
            WHERE (status='pending' AND due_at <= ?) OR (status='leased' AND lease_until <= ?)
            ORDER BY due_at, id LIMIT 1""",
            (now, now),
        ).fetchone()
        if row is None:
            con.commit()
            return None
        token = uuid.uuid4().hex
        con.execute(
            """UPDATE deliveries SET status='leased',lease_until=?,lease_token=?,
            attempts=attempts+1 WHERE id=?""",
            (now + lease_seconds, token, row["id"]),
        )
        attempt = con.execute(
            """INSERT INTO attempts(delivery_id,attempt_no,replay_round,started_at)
            VALUES(?,?,?,?)""",
            (row["id"], row["attempts"] + 1, row["replay_round"], now),
        ).lastrowid
        con.commit()
        return {**dict(row), "attempts": row["attempts"] + 1, "token": token, "attempt_id": attempt}


def next_due(database: Path) -> float | None:
    with connection(database) as con:
        return con.execute("""SELECT min(CASE WHEN status='leased' THEN lease_until ELSE due_at END)
            FROM deliveries WHERE status IN ('leased','pending')""").fetchone()[0]


def finish(
    database: Path,
    delivery: dict,
    now: float,
    *,
    kind: str | None = None,
    reason: str | None = None,
    retry_after: float | None = None,
) -> None:
    with connection(database) as con:
        con.execute("BEGIN IMMEDIATE")
        row = con.execute(
            "SELECT lease_token,status FROM deliveries WHERE id=?", (delivery["id"],)
        ).fetchone()
        if row["lease_token"] != delivery["token"] or row["status"] != "leased":
            con.rollback()
            return
        if kind:
            con.execute(
                "UPDATE deliveries SET status='acked',ack_kind=?,lease_token=NULL WHERE id=?",
                (kind, delivery["id"]),
            )
        elif retry_after is not None:
            con.execute(
                """UPDATE deliveries SET status='pending',due_at=?,lease_token=NULL,
                lease_until=NULL,reason=? WHERE id=?""",
                (now + retry_after, reason, delivery["id"]),
            )
            con.execute(
                "UPDATE attempts SET outcome='retry',reason=?,next_due=? WHERE id=?",
                (reason, now + retry_after, delivery["attempt_id"]),
            )
        else:
            con.execute(
                "UPDATE deliveries SET status='dead',reason=?,lease_token=NULL WHERE id=?",
                (reason, delivery["id"]),
            )
            con.execute(
                """INSERT INTO dlq VALUES(?,?,?,NULL) ON CONFLICT(delivery_id)
                DO UPDATE SET reason=excluded.reason,dead_at=excluded.dead_at,replayed_at=NULL""",
                (delivery["id"], reason, now),
            )
            con.execute(
                "UPDATE attempts SET outcome='dead',reason=? WHERE id=?",
                (reason, delivery["attempt_id"]),
            )
        con.commit()


def replay(database: Path, delivery_id: int, expected_reason: str, now: float) -> None:
    with connection(database) as con:
        con.execute("BEGIN IMMEDIATE")
        row = con.execute(
            "SELECT status,reason,replay_round FROM deliveries WHERE id=?", (delivery_id,)
        ).fetchone()
        if (
            not row
            or row["status"] != "dead"
            or row["reason"] != expected_reason
            or row["replay_round"] >= 3
        ):
            raise ValueError(
                "Replay requires matching dead-letter reason and fewer than 3 redrives"
            )
        con.execute(
            """UPDATE deliveries SET status='pending',attempts=0,replay_round=replay_round+1,
            due_at=?,lease_until=NULL,lease_token=NULL,reason=NULL WHERE id=?""",
            (now, delivery_id),
        )
        con.execute("UPDATE dlq SET replayed_at=? WHERE delivery_id=?", (now, delivery_id))
        con.commit()
