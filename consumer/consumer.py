"""StreamForge consumer: Avro decode -> process -> retry topic -> DLQ, with manual commits."""
import argparse
import random
import sqlite3
import threading
import time
import zlib
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient, SchemaRegistryError
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from prometheus_client import Counter, start_http_server

# ---------- Configuration ----------
BOOTSTRAP = "localhost:19092,localhost:29092,localhost:39092"
REGISTRY = "http://localhost:18081"
MAIN_TOPIC = "wiki.recentchange"
RETRY_TOPIC = "wiki.recentchange.retry"
DLQ_TOPIC = "wiki.recentchange.dlq"
MAIN_GROUP = "streamforge-main"
RETRY_GROUP = "streamforge-retry"
REPLAY_TOPIC = "wiki.recentchange.replay"
REPLAY_GROUP = "streamforge-replay"
DB_PATH = Path(__file__).resolve().parent / "processed.db"
KNOWN_TYPES = {"edit", "new", "log", "categorize", "external"}

# ---------- Metrics (port 8001) ----------
CONSUMED = Counter("events_consumed_total", "Messages read", ["source"])
PROCESSED = Counter("events_processed_total", "Events processed successfully")
RETRIED = Counter("events_retried_total", "Events sent to the retry topic")
DLQ_SENT = Counter("events_dlq_total", "Events sent to the DLQ", ["error_type"])

stats = {"consumed": 0, "processed": 0, "retried": 0, "dlq": 0}
stats_lock = threading.Lock()


def bump(key):
    with stats_lock:
        stats[key] += 1


class TransientError(Exception):
    """Temporary problem: retrying later may succeed."""


class PermanentError(Exception):
    """The event itself is bad: retrying will never help."""


# ---------- Database ----------
def open_db():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def init_db():
    conn = open_db()
    conn.execute("""CREATE TABLE IF NOT EXISTS events (
        wiki TEXT NOT NULL, id INTEGER NOT NULL, type TEXT, title TEXT,
        username TEXT, bot INTEGER, event_ts INTEGER, processed_at REAL,
        PRIMARY KEY (wiki, id))""")
    conn.commit()
    conn.close()


# ---------- Processing logic ----------
def process_record(record, conn, args):
    # Simulated failures, switched on only with command-line flags (for demos and tests)
    if args.stuck_rate and zlib.crc32(str(record["id"]).encode()) % 1000 < args.stuck_rate * 1000:
        raise TransientError("simulated: downstream service down (stuck event)")
    if args.transient_rate and random.random() < args.transient_rate:
        raise TransientError("simulated: temporary downstream timeout")
    if args.permanent_rate and random.random() < args.permanent_rate:
        raise PermanentError("simulated: record violates a business rule")

    # Real business rules: failing these is permanent
    if not record["title"].strip():
        raise PermanentError("title is blank")
    if record["type"] not in KNOWN_TYPES:
        raise PermanentError(f"unknown event type: {record['type']}")
    if record["timestamp"] > time.time() + 86400:
        raise PermanentError("timestamp is more than a day in the future")

    try:
        conn.execute(
            "INSERT OR IGNORE INTO events VALUES (?,?,?,?,?,?,?,?)",
            (record["wiki"], record["id"], record["type"], record["title"],
             record["user"], int(record["bot"]), record["timestamp"], time.time()))
        conn.commit()
    except sqlite3.OperationalError as e:
        raise TransientError(f"database busy: {e}") from e


# ---------- Helpers ----------
def is_transient_exception(e):
    if isinstance(e, (ConnectionError, TimeoutError, sqlite3.OperationalError)):
        return True
    if isinstance(e, SchemaRegistryError):
        return (e.http_status_code or 0) >= 500
    return type(e).__module__.split(".")[0] in ("httpx", "httpcore", "requests", "urllib3")


def headers_dict(msg):
    out = {}
    for k, v in (msg.headers() or []):
        out[k] = v.decode("utf-8", "replace") if isinstance(v, bytes) else (v or "")
    return out


def make_headers(d):
    return [(k, str(v).encode("utf-8")) for k, v in d.items()]


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def send(producer, topic, key, value, headers):
    """Publish and WAIT for the broker's confirmation. Raises if it was not delivered."""
    outcome = {}

    def cb(err, _msg):
        outcome["done"] = True
        outcome["err"] = err

    producer.produce(topic=topic, key=key, value=value, headers=headers, on_delivery=cb)
    producer.flush(15)
    if not outcome.get("done") or outcome.get("err"):
        raise RuntimeError(f"could not publish to {topic}: {outcome.get('err')}")


# ---------- Core: handle one message ----------
def handle(msg, deserializer, conn, producer, args):
    h = headers_dict(msg)
    retry_count = int(h.get("retry_count", 0))
    origin = {
        "original_topic": h.get("original_topic", msg.topic()),
        "original_partition": h.get("original_partition", msg.partition()),
        "original_offset": h.get("original_offset", msg.offset()),
    }
    where = f"p{origin['original_partition']}@{origin['original_offset']}"

    stage = "deserialize"
    try:
        record = deserializer(msg.value(), SerializationContext(MAIN_TOPIC, MessageField.VALUE))
        if record is None:
            raise PermanentError("empty message value")
        stage = "process"
        process_record(record, conn, args)
        PROCESSED.inc()
        bump("processed")
        return
    except TransientError as e:
        kind, etype, err = "transient", "transient_error", str(e)
    except PermanentError as e:
        kind, etype, err = "permanent", "validation_error", str(e)
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
        if is_transient_exception(e):
            kind, etype = "transient", "transient_error"
        elif stage == "deserialize":
            kind, etype = "permanent", "deserialization_error"
        else:
            kind, etype = "permanent", "unexpected_error"

    if kind == "transient" and retry_count < args.max_retries:
        delay = args.retry_base * (2 ** retry_count)  # 5s, 10s, 20s ...
        headers = {
            **origin,
            "retry_count": retry_count + 1,
            "next_retry_at_ms": int((time.time() + delay) * 1000),
            "error_type": etype,
            "last_error": err[:500],
            "first_failed_at": h.get("first_failed_at", now_iso()),
        }
        send(producer, RETRY_TOPIC, msg.key(), msg.value(), make_headers(headers))
        RETRIED.inc()
        bump("retried")
        print(f"[retry] {where} attempt {retry_count + 1}/{args.max_retries} in {delay}s: {err}")
        return

    if kind == "transient":
        etype = "retries_exhausted"
    headers = {
        "error_type": etype,
        "error_message": err[:500],
        **origin,
        "retry_count": retry_count,
        "failed_at": now_iso(),
        "consumer_group": MAIN_GROUP,
    }
    send(producer, DLQ_TOPIC, msg.key(), msg.value(), make_headers(headers))
    DLQ_SENT.labels(error_type=etype).inc()
    bump("dlq")
    print(f"[DLQ]   {where} {etype}: {err}")


def wait_until_due(msg, stop):
    """Retry worker: sleep until the message's backoff time has passed."""
    due_ms = int(headers_dict(msg).get("next_retry_at_ms", 0))
    while not stop.is_set():
        remaining = due_ms / 1000 - time.time()
        if remaining <= 0:
            return True
        time.sleep(min(remaining, 1))
    return False


# ---------- Worker thread ----------
def worker(topic, group, source, producer, args, stop):
    is_retry = source == "retry"
    conn = open_db()
    deserializer = AvroDeserializer(SchemaRegistryClient({"url": REGISTRY}))
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group,
        "enable.auto.commit": False,      # we commit manually, after handling
        "auto.offset.reset": "earliest",
        "max.poll.interval.ms": 300000,
    })
    consumer.subscribe([topic])
    print(f"[{source}] worker started on {topic}")
    try:
        while not stop.is_set():
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[{source}] consumer error: {msg.error()}")
                continue
            CONSUMED.labels(source=source).inc()
            bump("consumed")
            try:
                if is_retry and not wait_until_due(msg, stop):
                    break  # shutting down: do not commit, message is re-read next time
                handle(msg, deserializer, conn, producer, args)
                consumer.commit(message=msg, asynchronous=False)  # only after success
            except Exception as e:
                # Could not process or publish: do NOT commit, re-read this message
                print(f"[{source}] error, will retry the same message: {e}")
                consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
                time.sleep(2)
    finally:
        consumer.close()
        conn.close()
        print(f"[{source}] worker stopped")


def main():
    p = argparse.ArgumentParser(description="StreamForge consumer")
    p.add_argument("--max-retries", type=int, default=3)
    p.add_argument("--retry-base", type=float, default=5, help="first retry delay in seconds")
    p.add_argument("--transient-rate", type=float, default=0.0,
                   help="fraction of attempts that fail temporarily (recover on retry)")
    p.add_argument("--stuck-rate", type=float, default=0.0,
                   help="fraction of events that ALWAYS fail temporarily (end in the DLQ)")
    p.add_argument("--permanent-rate", type=float, default=0.0,
                   help="fraction of events that fail permanently")
    args = p.parse_args()

    init_db()
    start_http_server(8001)
    print("Metrics at http://localhost:8001/metrics")

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
    })
    stop = threading.Event()
    threads = [
        threading.Thread(target=worker, daemon=True,
                         args=(MAIN_TOPIC, MAIN_GROUP, "main", producer, args, stop)),
        threading.Thread(target=worker, daemon=True,
                         args=(RETRY_TOPIC, RETRY_GROUP, "retry", producer, args, stop)),
        threading.Thread(target=worker, daemon=True,
                         args=(REPLAY_TOPIC, REPLAY_GROUP, "replay", producer, args, stop)),
    ]
    for t in threads:
        t.start()

    try:
        while True:
            time.sleep(10)
            with stats_lock:
                print(f"consumed={stats['consumed']} processed={stats['processed']} "
                      f"retried={stats['retried']} dlq={stats['dlq']}")
    except KeyboardInterrupt:
        print("\nStopping...")
        stop.set()
    for t in threads:
        t.join(timeout=20)
    producer.flush(15)
    print(f"FINAL: {stats}")


if __name__ == "__main__":
    main()