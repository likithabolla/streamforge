"""StreamForge replay: re-stream historical events by timestamp or offset range."""
import argparse
import getpass
import json
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

BOOTSTRAP = "localhost:19092,localhost:29092,localhost:39092"
MAIN_TOPIC = "wiki.recentchange"
REPLAY_TOPIC = "wiki.recentchange.replay"
LOG_PATH = Path(__file__).resolve().parent / "replay_log.jsonl"

# Failure bookkeeping is dropped so a replayed message starts with a clean slate
STRIP_HEADERS = {"error_type", "error_message", "retry_count", "failed_at", "consumer_group",
                 "last_error", "next_retry_at_ms", "first_failed_at"}


def utc(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def parse_time(text):
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        sys.exit(f"Bad time '{text}'. Use ISO format in UTC, e.g. 2026-12-08T13:00:00Z")
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def parse_args():
    p = argparse.ArgumentParser(description="StreamForge replay tool")
    p.add_argument("--source-topic", default=MAIN_TOPIC)
    p.add_argument("--target-topic", default=REPLAY_TOPIC)
    p.add_argument("--from-time", help="start (inclusive), ISO UTC, e.g. 2026-12-08T13:00:00Z")
    p.add_argument("--to-time", help="end (exclusive), ISO UTC")
    p.add_argument("--last-minutes", type=float, help="events published in the last N minutes")
    p.add_argument("--all", action="store_true", help="the whole source topic")
    p.add_argument("--partition", type=int, help="offset mode: partition number")
    p.add_argument("--from-offset", type=int, help="offset mode: first offset (inclusive)")
    p.add_argument("--to-offset", type=int, help="offset mode: last offset (inclusive)")
    p.add_argument("--wiki", help="only events whose key (wiki) matches, e.g. enwiki")
    p.add_argument("--error-type", help="only DLQ messages with this error_type")
    p.add_argument("--rate", type=float, default=0, help="max messages per second (0 = unlimited)")
    p.add_argument("--dry-run", action="store_true", help="show what would be replayed, publish nothing")
    p.add_argument("--yes", action="store_true", help="skip the confirmation prompt")
    p.add_argument("--operator", default=getpass.getuser())
    p.add_argument("--reason", default="")
    a = p.parse_args()

    offset_mode = a.partition is not None or a.from_offset is not None or a.to_offset is not None
    chosen = [bool(a.from_time or a.to_time), a.last_minutes is not None, a.all, offset_mode]
    if sum(chosen) != 1:
        p.error("choose exactly one selection: --from-time/--to-time, --last-minutes, "
                "--all, or --partition with --from-offset")
    if offset_mode and (a.partition is None or a.from_offset is None):
        p.error("offset mode needs both --partition and --from-offset")
    return a


def offset_for_time(consumer, topic, partition, ts_ms, high):
    """First offset whose timestamp is >= ts_ms, or the end of the partition if none."""
    res = consumer.offsets_for_times([TopicPartition(topic, partition, ts_ms)], timeout=10)[0]
    return high if res.offset < 0 else res.offset


def compute_ranges(consumer, a):
    """Return ({partition: (start, end_exclusive)}, description)."""
    meta = consumer.list_topics(a.source_topic, timeout=10).topics[a.source_topic]
    parts = sorted(meta.partitions)
    wm = {p: consumer.get_watermark_offsets(TopicPartition(a.source_topic, p), timeout=10)
          for p in parts}

    if a.partition is not None:
        if a.partition not in wm:
            sys.exit(f"Partition {a.partition} does not exist in {a.source_topic}")
        lo, hi = wm[a.partition]
        end = hi if a.to_offset is None else min(a.to_offset + 1, hi)
        last = "end" if a.to_offset is None else a.to_offset
        desc = f"partition {a.partition}, offsets {a.from_offset}..{last}"
        return {a.partition: (max(a.from_offset, lo), end)}, desc

    from_ms = to_ms = None
    if a.all:
        desc = "whole topic"
    elif a.last_minutes is not None:
        from_ms = int((time.time() - a.last_minutes * 60) * 1000)
        desc = f"last {a.last_minutes:g} minutes"
    else:
        from_ms = parse_time(a.from_time) if a.from_time else None
        to_ms = parse_time(a.to_time) if a.to_time else None
        desc = f"time {a.from_time or 'earliest'} .. {a.to_time or 'now'} (UTC)"

    ranges = {}
    for p in parts:
        lo, hi = wm[p]
        start = offset_for_time(consumer, a.source_topic, p, from_ms, hi) if from_ms else lo
        end = offset_for_time(consumer, a.source_topic, p, to_ms, hi) if to_ms else hi
        ranges[p] = (start, end)
    return ranges, desc


def replay_partition(consumer, producer, a, p, start, end, replay_id, st, cb, t0):
    """Read offsets [start, end) of one partition and republish them."""
    info = {"read": 0, "sent": 0, "first_ts": None, "last_ts": None}
    if start >= end:
        return info

    consumer.assign([TopicPartition(a.source_topic, p, start)])
    idle, done = 0, False
    while not done:
        msg = consumer.poll(1.0)
        if msg is None:
            idle += 1
            if idle >= 30:
                print(f"  partition {p}: no data for 30s, moving on")
                break
            continue
        idle = 0
        if msg.error():
            print(f"  consumer error: {msg.error()}")
            continue
        if msg.offset() >= end:
            break
        if msg.offset() >= end - 1:
            done = True  # this is the last message of the range

        info["read"] += 1
        st["read"] += 1
        ts = msg.timestamp()[1]
        info["first_ts"] = ts if info["first_ts"] is None else info["first_ts"]
        info["last_ts"] = ts

        if msg.value() is None:
            st["skipped"] += 1
            continue
        key = msg.key()
        if a.wiki and (key or b"").decode("utf-8", "replace") != a.wiki:
            st["skipped"] += 1
            continue
        src = {k: (v if v is not None else b"") for k, v in (msg.headers() or [])}
        if a.error_type and src.get("error_type", b"").decode("utf-8", "replace") != a.error_type:
            st["skipped"] += 1
            continue

        headers = {k: v for k, v in src.items() if k not in STRIP_HEADERS}
        headers.setdefault("original_topic", a.source_topic.encode())
        headers.setdefault("original_partition", str(msg.partition()).encode())
        headers.setdefault("original_offset", str(msg.offset()).encode())
        headers.setdefault("original_timestamp_ms", str(ts).encode())
        headers["replay_id"] = replay_id.encode()
        headers["replayed_at"] = datetime.now(timezone.utc).isoformat().encode()
        headers["replay_operator"] = a.operator.encode()
        headers["replay_source_topic"] = a.source_topic.encode()

        if not a.dry_run:
            while True:
                try:
                    producer.produce(topic=a.target_topic, key=key, value=msg.value(),
                                     headers=list(headers.items()), on_delivery=cb)
                    break
                except BufferError:
                    producer.poll(1)
            producer.poll(0)
        st["queued"] += 1
        info["sent"] += 1

        if st["queued"] % 500 == 0:
            print(f"  ... {st['queued']} messages replayed")
        if a.rate:
            wait = st["queued"] / a.rate - (time.time() - t0)
            if wait > 0:
                time.sleep(wait)
    return info


def main():
    a = parse_args()
    replay_id = uuid.uuid4().hex[:8]
    started = time.time()
    requested_at = datetime.now(timezone.utc).isoformat()

    # Throwaway group + no commits: a replay can never move the live consumers' offsets
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"replay-{replay_id}",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})

    if a.source_topic == a.target_topic:
        sys.exit("Source and target topic must be different.")
    topics = consumer.list_topics(timeout=10).topics
    for t in (a.source_topic, a.target_topic):
        if t not in topics:
            sys.exit(f"Topic '{t}' does not exist.")

    ranges, desc = compute_ranges(consumer, a)
    total = sum(max(0, e - s) for s, e in ranges.values())

    print(f"Replay {replay_id}  ({'DRY RUN' if a.dry_run else 'LIVE'})")
    print(f"  {a.source_topic}  ->  {a.target_topic}")
    print(f"  selection: {desc}")
    if a.wiki:
        print(f"  filter: wiki = {a.wiki}")
    if a.error_type:
        print(f"  filter: error_type = {a.error_type}")
    for p, (s, e) in sorted(ranges.items()):
        print(f"  partition {p}: offsets {s} -> {e}  ({max(0, e - s)} messages)")
    print(f"  total to read: {total}")

    if not a.dry_run and total and not a.yes:
        if input("Type 'yes' to start the replay: ").strip().lower() != "yes":
            sys.exit("Cancelled.")

    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all",
                         "enable.idempotence": True, "linger.ms": 20})
    st = {"read": 0, "skipped": 0, "queued": 0, "delivered": 0, "failed": 0}

    def cb(err, _msg):
        if err is not None:
            st["failed"] += 1
            print(f"Delivery failed: {err}")
        else:
            st["delivered"] += 1

    status = "dry-run" if a.dry_run else "completed"
    t0 = time.time()
    try:
        for p, (s, e) in sorted(ranges.items()):
            info = replay_partition(consumer, producer, a, p, s, e, replay_id, st, cb, t0)
            span = (f"  [{utc(info['first_ts'])} .. {utc(info['last_ts'])} UTC]"
                    if info["first_ts"] else "")
            print(f"  partition {p}: read {info['read']}, replayed {info['sent']}{span}")
        if not a.dry_run:
            left = producer.flush(30)
            if left or st["failed"]:
                status = "failed"
    except KeyboardInterrupt:
        status = "interrupted"
        producer.flush(10)
    except Exception as e:
        status = f"error: {e}"
    finally:
        consumer.close()

    duration = round(time.time() - started, 2)
    entry = {
        "replay_id": replay_id, "operator": a.operator, "reason": a.reason,
        "requested_at": requested_at, "duration_s": duration,
        "source_topic": a.source_topic, "target_topic": a.target_topic,
        "selection": desc, "filters": {"wiki": a.wiki, "error_type": a.error_type},
        "ranges": {str(p): list(r) for p, r in ranges.items()},
        "dry_run": a.dry_run, "read": st["read"], "skipped": st["skipped"],
        "published": st["delivered"], "failed": st["failed"], "status": status,
    }
    with LOG_PATH.open("a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")

    print(f"\nRESULT: status={status} read={st['read']} skipped={st['skipped']} "
          f"published={st['delivered']} failed={st['failed']} time={duration}s")
    print(f"Logged to {LOG_PATH}")
    if status.startswith(("failed", "error")):
        sys.exit(1)


if __name__ == "__main__":
    main()