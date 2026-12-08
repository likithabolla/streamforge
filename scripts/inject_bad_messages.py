"""Publish deliberately bad messages to wiki.recentchange to exercise the consumer's DLQ."""
import time
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

BOOTSTRAP = "localhost:19092,localhost:29092,localhost:39092"
REGISTRY = "http://localhost:18081"
TOPIC = "wiki.recentchange"
SCHEMA = (Path(__file__).resolve().parent.parent / "schemas" / "recentchange.avsc").read_text(encoding="utf-8")

serializer = AvroSerializer(SchemaRegistryClient({"url": REGISTRY}), SCHEMA,
                            lambda obj, ctx: obj,
                            {"auto.register.schemas": False, "use.latest.version": True})


def avro(record):
    return serializer(record, SerializationContext(TOPIC, MessageField.VALUE))


base = {"id": 9000000, "type": "edit", "namespace": 0, "title": "Test page",
        "user": "tester", "bot": False, "wiki": "testwiki", "timestamp": int(time.time())}

messages = [
    ("not-avro", b"this is plain text, not Avro"),
    ("unknown-schema-id", b"\x00\x00\x00\x03\xe7garbage"),          # schema id 999 does not exist
    ("truncated-avro", avro(base)[:12]),
    ("blank-title", avro({**base, "id": 9000001, "title": "   "})),
    ("unknown-type", avro({**base, "id": 9000002, "type": "teleport"})),
    ("future-timestamp", avro({**base, "id": 9000003, "timestamp": int(time.time()) + 30 * 86400})),
]

producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})
for name, payload in messages:
    producer.produce(TOPIC, key=b"inject", value=payload)
    print("sent:", name)
producer.flush(15)
print("done")