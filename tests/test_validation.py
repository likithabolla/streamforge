"""Fast tests (no Kafka): producer validation rules and the consumer's business rules."""
import sqlite3
import time

import pytest

from helpers import make_args

VALID = {"id": 1, "type": "edit", "namespace": 0, "title": "Chennai", "user": "someone",
         "bot": False, "wiki": "enwiki", "timestamp": 1765100000}


@pytest.fixture
def mem_db():
    conn = sqlite3.connect(":memory:")
    conn.execute("""CREATE TABLE events (
        wiki TEXT NOT NULL, id INTEGER NOT NULL, type TEXT, title TEXT, username TEXT,
        bot INTEGER, event_ts INTEGER, processed_at REAL, PRIMARY KEY (wiki, id))""")
    yield conn
    conn.close()


# ---------- Producer: strict client-side validation ----------
def test_valid_event_passes(pm):
    assert pm.validate_record(VALID) is None


@pytest.mark.parametrize("field,bad_value", [
    ("id", None), ("timestamp", "yesterday"), ("title", None), ("bot", "maybe")])
def test_invalid_event_is_rejected(pm, field, bad_value):
    reason = pm.validate_record({**VALID, field: bad_value})
    assert reason is not None
    assert field in reason


def test_missing_field_is_rejected(pm):
    record = pm.to_record({k: v for k, v in VALID.items() if k != "id"})
    assert record["id"] is None
    assert pm.validate_record(record) is not None


def test_extra_wikimedia_fields_are_dropped(pm):
    record = pm.to_record({**VALID, "meta": {"domain": "x"}, "server_name": "en.wikipedia.org"})
    assert set(record) == set(pm.FIELDS)
    assert pm.validate_record(record) is None


# ---------- Consumer: permanent errors and idempotent writes ----------
def test_blank_title_is_permanent_error(cm_module, mem_db):
    with pytest.raises(cm_module.PermanentError):
        cm_module.process_record({**VALID, "title": "   "}, mem_db, make_args())


def test_unknown_event_type_is_permanent_error(cm_module, mem_db):
    with pytest.raises(cm_module.PermanentError):
        cm_module.process_record({**VALID, "type": "teleport"}, mem_db, make_args())


def test_future_timestamp_is_permanent_error(cm_module, mem_db):
    future = int(time.time()) + 30 * 86400
    with pytest.raises(cm_module.PermanentError):
        cm_module.process_record({**VALID, "timestamp": future}, mem_db, make_args())


def test_duplicate_event_is_stored_once(cm_module, mem_db):
    for _ in range(2):
        cm_module.process_record(dict(VALID), mem_db, make_args())
    assert mem_db.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1