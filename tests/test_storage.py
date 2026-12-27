from datetime import UTC, datetime

import pytest

from eventflow.storage import claim, connection, finish, initialize, next_due, publish, replay
from eventflow.synthetic import build_scenario

REFERENCE = datetime(2026, 12, 27, 12, tzinfo=UTC)


@pytest.fixture
def database(tmp_path):
    path = tmp_path / "queue.sqlite"
    initialize(path)
    return path


def test_initialization_preserves_existing_durable_deliveries(database):
    event = build_scenario("normal", REFERENCE)[0]
    delivery_id = publish(database, event, 100)
    initialize(database)
    assert next_due(database) == 100
    delivery = claim(database, 100, 10)
    assert delivery["id"] == delivery_id
    assert delivery["attempts"] == 1
    assert next_due(database) == 110


def test_expired_lease_reclaims_same_delivery_and_fences_stale_ack(database):
    publish(database, build_scenario("normal", REFERENCE)[0], 100)
    old = claim(database, 100, 10)
    assert claim(database, 109.999, 10) is None
    new = claim(database, 110, 10)
    assert old["id"] == new["id"]
    assert old["token"] != new["token"]
    assert new["attempts"] == 2
    finish(database, old, 111, kind="applied")
    with connection(database) as con:
        current = con.execute("SELECT status,lease_token FROM deliveries").fetchone()
    assert tuple(current) == ("leased", new["token"])
    finish(database, new, 111, kind="duplicate")
    assert next_due(database) is None
    with connection(database) as con:
        assert tuple(con.execute("SELECT status,ack_kind FROM deliveries").fetchone()) == (
            "acked",
            "duplicate",
        )


def test_retry_due_is_durable_and_cannot_be_claimed_early(database):
    publish(database, build_scenario("normal", REFERENCE)[0], 100)
    delivery = claim(database, 100, 10)
    finish(database, delivery, 100, reason="temporary", retry_after=5)
    assert next_due(database) == 105
    assert claim(database, 104.999, 10) is None
    assert claim(database, 105, 10)["attempts"] == 2
    with connection(database) as con:
        row = con.execute(
            "SELECT outcome,reason,next_due FROM attempts ORDER BY id LIMIT 1"
        ).fetchone()
    assert tuple(row) == ("retry", "temporary", 105)


def test_replay_requires_reason_match_and_has_a_persisted_redrive_limit(database):
    delivery_id = publish(database, build_scenario("normal", REFERENCE)[0], 100)
    delivery = claim(database, 100, 10)
    finish(database, delivery, 100, reason="permanent")
    with pytest.raises(ValueError):
        replay(database, delivery_id, "wrong_reason", 200)
    for replay_round in (1, 2, 3):
        now = 200 + replay_round
        replay(database, delivery_id, "permanent", now)
        delivery = claim(database, now, 10)
        assert delivery["replay_round"] == replay_round
        assert delivery["attempts"] == 1
        finish(database, delivery, now, reason="permanent")
    with pytest.raises(ValueError):
        replay(database, delivery_id, "permanent", 300)
    with connection(database) as con:
        assert con.execute("SELECT count(*) FROM dlq").fetchone()[0] == 1
        assert con.execute("SELECT count(*) FROM attempts").fetchone()[0] == 4
        assert con.execute("SELECT count(DISTINCT replay_round) FROM attempts").fetchone()[0] == 4
