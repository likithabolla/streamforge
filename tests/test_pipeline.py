"""End-to-end tests: zero message loss, DLQ routing, retries, crash recovery, replay, schema versions."""
import os
import random
import re
import struct
import subprocess
import sys
from collections import Counter

import pytest

from helpers import (DLQ_TOPIC, MAIN_TOPIC, Pipeline, ROOT, avro_bytes, db_delete, db_ids,
                     db_rows, is_stuck, make_args, make_bad_payloads, make_event, new_marker,
                     publish, read_dlq, try_decode, wait_until)

pytestmark = pytest.mark.pipeline


def test_every_event_is_accounted_for(cm, idle_groups):
    """Healthy events -> database. Stuck events -> DLQ after 3 retries. Garbage -> DLQ at once."""
    marker = new_marker("loss")
    base_id = random.randint(10**9, 10**12)
    n, stuck_rate = 300, 0.05

    events = [make_event(i, marker, base_id) for i in range(n)]
    stuck_ids = {e["id"] for e in events if is_stuck(e["id"], stuck_rate)}
    healthy_ids = {e["id"] for e in events} - stuck_ids
    bad = make_bad_payloads(marker, base_id + n)
    assert stuck_ids, "no event hit the simulated failure; just rerun the test"

    publish([(marker, avro_bytes(e)) for e in events]
            + [(marker, payload) for payload, _ in bad.values()])
    sent_total = n + len(bad)
    expected_dlq = len(stuck_ids) + len(bad)

    with Pipeline(cm, make_args(stuck_rate=stuck_rate, retry_base=1.0)):
        wait_until(lambda: db_ids(marker) == healthy_ids, 180, what="healthy events in the database")
        wait_until(lambda: len(read_dlq(marker)) >= expected_dlq, 90, interval=3,
                   what="failed events in the DLQ")

    stored = db_ids(marker)
    dlq = read_dlq(marker)
    bad_payloads = {payload for payload, _ in bad.values()}
    by_payload = {item["value"]: item for item in dlq}
    stuck_in_dlq = {try_decode(i["value"])["id"]: i for i in dlq if i["value"] not in bad_payloads}

    assert stored == healthy_ids                              # every healthy event, nothing extra
    assert set(stuck_in_dlq) == stuck_ids                     # exactly the stuck ones failed
    for item in stuck_in_dlq.values():
        assert item["headers"]["error_type"] == "retries_exhausted"
        assert item["headers"]["retry_count"] == "3"
    for name, (payload, expected_type) in bad.items():
        assert payload in by_payload, f"'{name}' never reached the DLQ"
        assert by_payload[payload]["headers"]["error_type"] == expected_type, name
    for item in dlq:                                          # provenance for every dead letter
        assert item["headers"]["original_topic"] == MAIN_TOPIC
        assert item["headers"]["original_offset"].isdigit()

    assert len(dlq) == expected_dlq                           # no duplicates in the DLQ
    assert len(stored) + len(dlq) == sent_total               # the zero-loss identity
    assert not (stored & set(stuck_in_dlq))                   # nothing is both stored and dead


def test_transient_failures_recover_without_loss(cm, idle_groups):
    """Random temporary failures: retries must rescue (almost) everything, and lose nothing."""
    marker = new_marker("retry")
    base_id = random.randint(10**9, 10**12)
    n = 100
    events = [make_event(i, marker, base_id) for i in range(n)]
    all_ids = {e["id"] for e in events}
    publish([(marker, avro_bytes(e)) for e in events])

    retried_before = cm.stats["retried"]
    with Pipeline(cm, make_args(transient_rate=0.1, retry_base=1.0)):
        wait_until(lambda: len(db_ids(marker)) + len(read_dlq(marker)) == n, 180, interval=3,
                   what="every event to be stored or dead-lettered")

    stored = db_ids(marker)
    dlq_ids = {try_decode(i["value"])["id"] for i in read_dlq(marker)}
    assert cm.stats["retried"] > retried_before            # retries really happened
    assert stored | dlq_ids == all_ids                     # nothing lost
    assert not (stored & dlq_ids)
    for item in read_dlq(marker):                          # anything dead-lettered used all retries
        assert item["headers"]["error_type"] == "retries_exhausted"


def test_crash_between_processing_and_commit_loses_nothing(cm, idle_groups, monkeypatch):
    """Kill the consumer right after a database write but before its offset commit."""
    marker = new_marker("crash")
    base_id = random.randint(10**9, 10**12)
    n, crash_at = 1000, 300
    events = [make_event(i, marker, base_id) for i in range(n)]
    ids = {e["id"] for e in events}
    publish([(marker, avro_bytes(e)) for e in events])

    marker_key = marker.encode()
    state = {"handled": 0, "armed": True, "seen": Counter()}
    original_handle = cm.handle

    def crashing_handle(msg, *args, **kwargs):
        original_handle(msg, *args, **kwargs)            # processed and stored...
        if msg.key() == marker_key:
            state["seen"][(msg.partition(), msg.offset())] += 1
            state["handled"] += 1
            if state["armed"] and state["handled"] == crash_at:
                raise SystemExit("simulated crash before the offset commit")

    monkeypatch.setattr(cm, "handle", crashing_handle)

    # Phase 1: the consumer dies in the middle of the stream
    with Pipeline(cm, make_args()) as p:
        p.threads["main"].join(timeout=180)
        assert not p.threads["main"].is_alive(), "the simulated crash never happened"
    stored = db_ids(marker)
    assert len(stored) == crash_at
    assert stored < ids                                   # events were still waiting

    # Phase 2: a fresh consumer resumes from the last committed offset
    state["armed"] = False
    with Pipeline(cm, make_args()):
        wait_until(lambda: db_ids(marker) == ids, 180, what="all events after the restart")

    redelivered = [key for key, count in state["seen"].items() if count > 1]
    assert db_ids(marker) == ids                          # zero loss
    assert len(redelivered) >= 1                          # the uncommitted event was read again...
    assert len(db_rows(marker)) == n                      # ...and stored only once


def test_replay_restores_deleted_rows(cm, idle_groups):
    """Delete rows (simulated data loss), replay them from Kafka, expect identical data."""
    marker = new_marker("replay")
    base_id = random.randint(10**9, 10**12)
    n = 150
    events = [make_event(i, marker, base_id) for i in range(n)]
    ids = {e["id"] for e in events}
    publish([(marker, avro_bytes(e)) for e in events])

    with Pipeline(cm, make_args(), sources=("main", "retry", "replay")):
        wait_until(lambda: db_ids(marker) == ids, 180, what="initial processing")
        before = db_rows(marker)

        db_delete(marker)                                 # the data loss
        assert db_ids(marker) == set()

        proc = subprocess.run(
            [sys.executable, str(ROOT / "replay" / "replay.py"), "--last-minutes", "30",
             "--wiki", marker, "--yes", "--operator", "pytest",
             "--reason", "integration test: restore deleted rows"],
            capture_output=True, text=True, cwd=str(ROOT), timeout=300,
            env={**os.environ, "PYTHONIOENCODING": "utf-8"})
        assert proc.returncode == 0, proc.stdout + proc.stderr
        published = re.search(r"published=(\d+)", proc.stdout)
        assert published and int(published.group(1)) == n, proc.stdout
        assert "failed=0" in proc.stdout

        wait_until(lambda: db_ids(marker) == ids, 180, what="replayed rows to be re-processed")
        after = db_rows(marker)

    assert after == before                                # same ids and same content


def test_old_and_new_schema_versions_both_flow_through(cm, idle_groups, schema_v2):
    """Events written with schema v1 and with schema v2 are both consumed without loss."""
    marker = new_marker("evolve")
    base_id = random.randint(10**9, 10**12)
    n = 40
    v1_events = [make_event(i, marker, base_id) for i in range(n)]
    v2_events = [make_event(n + i, marker, base_id, comment=(f"summary {i}" if i % 2 else None))
                 for i in range(n)]
    v1_payloads = [avro_bytes(e, version=1) for e in v1_events]
    v2_payloads = [avro_bytes(e, version=2) for e in v2_events]

    v1_id = struct.unpack(">I", v1_payloads[0][1:5])[0]
    v2_id = struct.unpack(">I", v2_payloads[0][1:5])[0]
    assert v1_id != v2_id                                  # really two different schema ids on the wire

    ids = {e["id"] for e in v1_events + v2_events}
    publish([(marker, p) for p in v1_payloads + v2_payloads])

    with Pipeline(cm, make_args()):
        wait_until(lambda: db_ids(marker) == ids, 180, what="events of both schema versions")

    assert db_ids(marker) == ids
    assert read_dlq(marker) == []                          # nothing failed to decode