"""Zero-loss accounting: main topic messages = DB rows + DLQ messages."""
import sqlite3
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

BOOTSTRAP = "localhost:19092,localhost:29092,localhost:39092"
DB = Path(__file__).resolve().parent.parent / "consumer" / "processed.db"

c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "accounting-check"})


def count(topic):
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    total = 0
    for p in parts:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        total += hi - lo
    return total


main = count("wiki.recentchange")
dlq = count("wiki.recentchange.dlq")
rows = sqlite3.connect(DB).execute("select count(*) from events").fetchone()[0]
c.close()

print(f"main topic messages : {main}")
print(f"database rows       : {rows}")
print(f"DLQ messages        : {dlq}")
print(f"rows + DLQ          : {rows + dlq}")
print(f"difference          : {main - rows - dlq}")