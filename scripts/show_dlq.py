"""Print every message in the DLQ with its error headers, plus a summary."""
import uuid
from collections import Counter

from confluent_kafka import Consumer

BOOTSTRAP = "localhost:19092,localhost:29092,localhost:39092"
DLQ = "wiki.recentchange.dlq"
SHOW = ["error_type", "error_message", "original_topic", "original_partition",
        "original_offset", "retry_count", "failed_at"]

c = Consumer({"bootstrap.servers": BOOTSTRAP,
              "group.id": f"dlq-viewer-{uuid.uuid4().hex[:8]}",
              "auto.offset.reset": "earliest", "enable.auto.commit": False})
c.subscribe([DLQ])

types, count, idle = Counter(), 0, 0
while idle < 10:                      # stop after ~10 quiet seconds
    msg = c.poll(1.0)
    if msg is None or msg.error():
        idle += 1
        continue
    idle = 0
    count += 1
    h = {k: (v.decode("utf-8", "replace") if v else "") for k, v in (msg.headers() or [])}
    types[h.get("error_type", "?")] += 1
    print(f"--- DLQ message {count} (partition {msg.partition()}, offset {msg.offset()})")
    for k in SHOW:
        print(f"  {k}: {h.get(k)}")
    print(f"  original payload: {len(msg.value() or b'')} bytes kept untouched")
c.close()
print(f"\nTOTAL in DLQ: {count}")
for t, n in types.items():
    print(f"  {t}: {n}")