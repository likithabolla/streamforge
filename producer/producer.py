"""StreamForge producer: Wikimedia recentchange -> validate against Avro schema -> Redpanda."""
import argparse
import json
import random
import time
from pathlib import Path

import fastavro
import requests
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationError, StringSerializer
from fastavro.validation import ValidationError, validate
from prometheus_client import Counter, start_http_server

# ---------- Configuration ----------
STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
USER_AGENT = "StreamForge/1.0 (internship project; contact: likithabolla13@gmail.com)"
BOOTSTRAP = "localhost:19092,localhost:29092,localhost:39092"
REGISTRY = "http://localhost:18081"
TOPIC = "wiki.recentchange"

HERE = Path(__file__).resolve().parent
SCHEMA_PATH = HERE.parent / "schemas" / "recentchange.avsc"
REJECTED_PATH = HERE / "rejected.jsonl"

# ---------- Metrics ----------
RECEIVED = Counter("events_received_total", "Events read from the Wikimedia stream")
PRODUCED = Counter("events_produced_total", "Events delivered to Kafka")
REJECTED = Counter("events_rejected_total", "Events rejected by schema validation")
DELIVERY_FAILED = Counter("events_delivery_failed_total", "Valid events Kafka failed to accept")

stats = {"received": 0, "queued": 0, "delivered": 0, "failed": 0, "rejected": 0}

# ---------- Schema ----------
schema_str = SCHEMA_PATH.read_text(encoding="utf-8")
parsed_schema = fastavro.parse_schema(json.loads(schema_str))
FIELDS = [f["name"] for f in parsed_schema["fields"]]


def to_record(event):
    """Keep only the fields in our schema. A missing field becomes None (and fails validation)."""
    return {name: event.get(name) for name in FIELDS}


def validate_record(record):
    """Return None if valid, otherwise a short reason string."""
    try:
        validate(record, parsed_schema, raise_errors=True)
        return None
    except ValidationError as e:
        return str(e)[:300]


def corrupt(record):
    """Deliberately break a record (used to demo rejection and, later, the DLQ)."""
    bad = dict(record)
    kind = random.choice(["missing_id", "timestamp_as_text", "null_title", "bot_as_text"])
    if kind == "missing_id":
        bad["id"] = None
    elif kind == "timestamp_as_text":
        bad["timestamp"] = "yesterday"
    elif kind == "null_title":
        bad["title"] = None
    else:
        bad["bot"] = "maybe"
    return bad


def reject(reason, original):
    stats["rejected"] += 1
    REJECTED.inc()
    line = {"rejected_at": time.time(), "reason": reason, "event": original}
    with REJECTED_PATH.open("a", encoding="utf-8") as f:
        f.write(json.dumps(line, default=str) + "\n")


# ---------- Kafka ----------
def on_delivery(err, msg):
    if err is not None:
        stats["failed"] += 1
        DELIVERY_FAILED.inc()
        print(f"Delivery failed: {err}")
    else:
        stats["delivered"] += 1
        PRODUCED.inc()


def build_producer():
    registry = SchemaRegistryClient({"url": REGISTRY})
    serializer = AvroSerializer(
        registry,
        schema_str,
        lambda obj, ctx: obj,  # records are already plain dicts
        {"auto.register.schemas": False, "use.latest.version": True},
    )
    return SerializingProducer({
        "bootstrap.servers": BOOTSTRAP,
        "key.serializer": StringSerializer("utf_8"),
        "value.serializer": serializer,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 50,
    })


# ---------- Stream ----------
def read_stream():
    """Yield the raw JSON text of each event from the Wikimedia SSE stream."""
    headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}
    with requests.get(STREAM_URL, headers=headers, stream=True, timeout=(10, 60)) as resp:
        resp.raise_for_status()
        resp.encoding = "utf-8"
        for line in resp.iter_lines(decode_unicode=True):
            if line and line.startswith("data:"):
                yield line[5:].strip()


def process(producer, payload, bad_rate):
    try:
        event = json.loads(payload)
    except json.JSONDecodeError:
        reject("malformed JSON", payload)
        return
    if not isinstance(event, dict):
        reject("not a JSON object", event)
        return

    record = to_record(event)
    if bad_rate and random.random() < bad_rate:
        record = corrupt(record)

    problem = validate_record(record)
    if problem:
        reject(problem, record)
        return

    for _ in range(3):
        try:
            producer.produce(topic=TOPIC, key=record["wiki"], value=record,
                             on_delivery=on_delivery)
            stats["queued"] += 1
            break
        except BufferError:
            producer.poll(1)
        except SerializationError as e:
            reject(f"serializer: {e}", record)
            break
    producer.poll(0)


def main():
    parser = argparse.ArgumentParser(description="StreamForge validating producer")
    parser.add_argument("--max-events", type=int, default=0,
                        help="stop after N events (0 = run until Ctrl+C)")
    parser.add_argument("--bad-rate", type=float, default=0.0,
                        help="fraction of events to corrupt on purpose, e.g. 0.1")
    args = parser.parse_args()

    start_http_server(8000)
    print("Metrics at http://localhost:8000/metrics")
    producer = build_producer()
    backoff = 1

    try:
        while True:
            try:
                for payload in read_stream():
                    backoff = 1
                    stats["received"] += 1
                    RECEIVED.inc()
                    process(producer, payload, args.bad_rate)

                    if stats["received"] % 100 == 0:
                        print(f"received={stats['received']} queued={stats['queued']} "
                              f"rejected={stats['rejected']}")
                    if args.max_events and stats["received"] >= args.max_events:
                        return
            except requests.RequestException as e:
                print(f"Stream error: {e}. Reconnecting in {backoff}s...")
                time.sleep(backoff)
                backoff = min(backoff * 2, 30)
    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        producer.flush(15)
        print(f"FINAL: {stats}")


if __name__ == "__main__":
    main()