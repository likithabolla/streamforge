"""Helpers shared by the StreamForge integration tests."""
import io
import json
import sqlite3
import struct
import threading
import time
import uuid
import zlib
from argparse import Namespace
from pathlib import Path

import fastavro
import requests
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

ROOT = Path(__file__).resolve().parent.parent
BOOTSTRAP = "localhost:19092,localhost:29092,localhost:39092"
REGISTRY = "http://localhost:18081"
MAIN_SUBJECT = "wiki.recentchange-value"
MAIN_TOPIC = "wiki.recentchange"
DLQ_TOPIC = "wiki.recentchange.dlq"
DB_PATH = ROOT / "consumer" / "processed.db"
SR_HEADERS = {"Content-Type": "application/vnd.schemaregistry.v1+json"}


# ---------- Avro in the Confluent wire format ----------
_schemas = {}


def registry_version(version, subject=MAIN_SUBJECT):
    """(schema id, parsed schema) of one registered version."""
    key = (subject, version)
    if key not in _schemas:
        r = requests.get(f"{REGISTRY}/subjects/{subject}/versions/{version}", timeout=10)
        r.raise_for_status()
        doc = r.json()
        _schemas[key] = (doc["id"], fastavro.parse_schema(json.loads(doc["schema"])))
    return _schemas[key]


def avro_bytes(record, version=1):
    """magic byte 0 + 4-byte schema id + Avro body, exactly what the producer sends."""
    schema_id, parsed = registry_version(version)
    buf = io.BytesIO()
    buf.write(b"\x00" + struct.pack(">I", schema_id))
    fastavro.schemaless_writer(buf, parsed, record)
    return buf.getvalue()


_deserializer = AvroDeserializer(SchemaRegistryClient({"url": REGISTRY}))


def try_decode(value):
    try:
        return _deserializer(value, SerializationContext(MAIN_TOPIC, MessageField.VALUE))
    except Exception:
        return None


# ---------- Test data ----------
def new_marker(prefix):
    return f"itest-{prefix}-{uuid.uuid4().hex[:6]}"


def make_event(i, marker, base_id, **overrides):
    event = {"id": base_id + i, "type": "edit", "namespace": 0,
             "title": f"Integration test page {i}", "user": "pytest", "bot": False,
             "wiki": marker, "timestamp": int(time.time())}
    event.update(overrides)
    return event


def make_bad_payloads(marker, base_id):
    """name -> (payload bytes, DLQ error_type the consumer must assign)."""
    now = int(time.time())
    good = avro_bytes(make_event(0, marker, base_id))
    return {
        "not-avro": (b"this is plain text, not Avro", "deserialization_error"),
        "unknown-schema-id": (b"\x00\x00\x00\x03\xe7garbage", "deserialization_error"),
        "truncated-avro": (good[:12], "deserialization_error"),
        "blank-title": (avro_bytes(make_event(1, marker, base_id, title="   ")), "validation_error"),
        "unknown-type": (avro_bytes(make_event(2, marker, base_id, type="teleport")), "validation_error"),
        "future-timestamp": (avro_bytes(make_event(3, marker, base_id, timestamp=now + 30 * 86400)),
                             "validation_error"),
    }


def is_stuck(event_id, rate):
    """Mirror of the consumer's --stuck-rate rule: which events always fail temporarily."""
    return zlib.crc32(str(event_id).encode()) % 1000 < rate * 1000


def make_args(**overrides):
    base = dict(max_retries=3, retry_base=1.0, transient_rate=0.0, stuck_rate=0.0, permanent_rate=0.0)
    base.update(overrides)
    return Namespace(**base)


# ---------- Kafka ----------
def publish(items, topic=MAIN_TOPIC):
    """Send (key, value) pairs and block until the brokers confirm every one."""
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all",
                         "enable.idempotence": True, "linger.ms": 20})
    failures = []

    def on_delivery(err, _msg):
        if err is not None:
            failures.append(str(err))

    for key, value in items:
        while True:
            try:
                producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)
    remaining = producer.flush(60)
    assert remaining == 0, f"{remaining} messages were not delivered"
    assert not failures, f"deliveries failed: {failures[:3]}"


def read_dlq(marker):
    """Every DLQ message whose key is `marker`, with its headers decoded."""
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"itest-dlq-{uuid.uuid4().hex[:8]}",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    items = []
    try:
        md = c.list_topics(DLQ_TOPIC, timeout=10).topics[DLQ_TOPIC]
        assign, last = [], {}
        for p in sorted(md.partitions):
            lo, hi = c.get_watermark_offsets(TopicPartition(DLQ_TOPIC, p), timeout=10)
            if hi > lo:
                assign.append(TopicPartition(DLQ_TOPIC, p, lo))
                last[p] = hi - 1
        if not assign:
            return items
        c.assign(assign)
        idle = 0
        while last and idle < 10:
            m = c.poll(1.0)
            if m is None or m.error():
                idle += 1
                continue
            idle = 0
            if m.key() == marker.encode():
                items.append({
                    "value": m.value(),
                    "headers": {k: (v.decode("utf-8", "replace") if v else "")
                                for k, v in (m.headers() or [])},
                })
            if m.offset() >= last.get(m.partition(), -1):
                last.pop(m.partition(), None)
    finally:
        c.close()
    return items


# ---------- Database ----------
def _query(sql, params=()):
    conn = sqlite3.connect(DB_PATH, timeout=10)
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def db_ids(marker):
    return {r[0] for r in _query("SELECT id FROM events WHERE wiki=?", (marker,))}


def db_rows(marker):
    return _query("SELECT id, type, title, username, bot, event_ts FROM events "
                  "WHERE wiki=? ORDER BY id", (marker,))


def db_delete(marker):
    conn = sqlite3.connect(DB_PATH, timeout=10)
    try:
        conn.execute("DELETE FROM events WHERE wiki=?", (marker,))
        conn.commit()
    finally:
        conn.close()


# ---------- Running the real consumer code inside the test ----------
class Pipeline:
    """Runs the real workers from consumer/consumer.py in background threads."""

    def __init__(self, cm, args, sources=("main", "retry")):
        self.cm, self.args, self.sources = cm, args, sources
        self.stop = threading.Event()
        self.threads = {}
        self.producer = None

    def __enter__(self):
        cm = self.cm
        self.producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all",
                                  "enable.idempotence": True})
        spec = {"main": (cm.MAIN_TOPIC, cm.MAIN_GROUP),
                "retry": (cm.RETRY_TOPIC, cm.RETRY_GROUP),
                "replay": (cm.REPLAY_TOPIC, cm.REPLAY_GROUP)}
        for source in self.sources:
            topic, group = spec[source]
            t = threading.Thread(target=cm.worker, daemon=True,
                                 args=(topic, group, source, self.producer, self.args, self.stop))
            t.start()
            self.threads[source] = t
        return self

    def __exit__(self, *exc):
        self.stop.set()
        for t in self.threads.values():
            t.join(timeout=30)
        if self.producer:
            self.producer.flush(15)
        return False


def wait_until(predicate, timeout, interval=0.5, what="the condition"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout}s waiting for {what}")