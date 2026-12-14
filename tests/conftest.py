"""pytest fixtures: stack checks, the real consumer/producer modules, throwaway schema subjects."""
import inspect
import json
import time
import uuid

import pytest
import requests
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient

from helpers import BOOTSTRAP, MAIN_SUBJECT, REGISTRY, ROOT, SR_HEADERS


@pytest.fixture(scope="session")
def registry_up():
    try:
        requests.get(f"{REGISTRY}/subjects", timeout=5).raise_for_status()
    except Exception as e:
        pytest.exit(f"Schema Registry not reachable at {REGISTRY} ({e}). "
                    "Start the stack: cd infra, then docker compose up -d", returncode=2)


@pytest.fixture(scope="session")
def stack_up(registry_up):
    try:
        Producer({"bootstrap.servers": BOOTSTRAP}).list_topics(timeout=10)
    except Exception as e:
        pytest.exit(f"Redpanda brokers not reachable ({e}). "
                    "Start the stack: cd infra, then docker compose up -d", returncode=2)


@pytest.fixture(scope="session")
def pm():
    """The real producer module (imported, not run)."""
    from producer import producer as module
    return module


@pytest.fixture(scope="session")
def cm_module():
    """The real consumer module (imported, not run)."""
    from consumer import consumer as module
    return module


@pytest.fixture(scope="session")
def cm(stack_up, cm_module):
    if "source" not in inspect.signature(cm_module.worker).parameters:
        pytest.exit("consumer/consumer.py is missing the Milestone 4 changes "
                    "(worker(topic, group, source, ...)). Apply Step 2 of Milestone 4 first.",
                    returncode=2)
    cm_module.init_db()
    return cm_module


@pytest.fixture
def idle_groups(cm):
    """The tests start their own consumer, so no other consumer may be in the groups."""
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    deadline = time.time() + 75   # a killed consumer lingers until its session times out
    while True:
        busy = {}
        for group in (cm.MAIN_GROUP, cm.RETRY_GROUP, cm.REPLAY_GROUP):
            try:
                d = admin.describe_consumer_groups([group])[group].result(timeout=10)
                if d.members:
                    busy[group] = len(d.members)
            except Exception:
                pass
        if not busy:
            return
        if time.time() > deadline:
            pytest.fail(f"These consumer groups still have active members: {busy}. "
                        "Stop consumer/consumer.py (Ctrl+C), wait 10 seconds and rerun.")
        time.sleep(3)


@pytest.fixture(scope="session")
def schema_v2(registry_up):
    """Make sure the real subject has the v2 schema (adds an optional 'comment' field)."""
    v1 = json.loads((ROOT / "schemas" / "recentchange.avsc").read_text(encoding="utf-8"))
    v2 = json.loads(json.dumps(v1))
    if not any(f["name"] == "comment" for f in v2["fields"]):
        v2["fields"].append({"name": "comment", "type": ["null", "string"], "default": None,
                             "doc": "Edit summary (added in v2)"})
    r = requests.post(f"{REGISTRY}/subjects/{MAIN_SUBJECT}/versions", headers=SR_HEADERS,
                      json={"schema": json.dumps(v2), "schemaType": "AVRO"}, timeout=10)
    assert r.status_code == 200, f"could not register v2: {r.text}"
    return r.json()["id"]


@pytest.fixture
def subject_factory(registry_up):
    """Creates throwaway subjects with a chosen compatibility mode, and deletes them afterwards."""
    from test_schema_compatibility import BASE
    created = []

    def make(mode):
        subject = f"itest-schema-{uuid.uuid4().hex[:8]}-value"
        r = requests.put(f"{REGISTRY}/config/{subject}", headers=SR_HEADERS,
                         json={"compatibility": mode}, timeout=10)
        r.raise_for_status()
        r = requests.post(f"{REGISTRY}/subjects/{subject}/versions", headers=SR_HEADERS,
                          json={"schema": json.dumps(BASE), "schemaType": "AVRO"}, timeout=10)
        r.raise_for_status()
        created.append(subject)
        return subject

    yield make
    for subject in created:
        for url in (f"{REGISTRY}/subjects/{subject}",
                    f"{REGISTRY}/subjects/{subject}?permanent=true",
                    f"{REGISTRY}/config/{subject}"):
            try:
                requests.delete(url, timeout=10)
            except Exception:
                pass