"""StreamForge API: lag, throughput, schemas, DLQ and replay for the operations console."""
import json
import os
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from math import isfinite
from pathlib import Path
from typing import Literal, Optional

import requests
from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from fastapi import FastAPI, HTTPException, Response
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Gauge, generate_latest
from pydantic import BaseModel, Field

# ---------- Configuration ----------
BOOTSTRAP = "localhost:19092,localhost:29092,localhost:39092"
REGISTRY = "http://localhost:18081"
PROMETHEUS = "http://localhost:9090"
MAIN_TOPIC = "wiki.recentchange"
DLQ_TOPIC = "wiki.recentchange.dlq"
TOPICS = [MAIN_TOPIC, "wiki.recentchange.retry", DLQ_TOPIC, "wiki.recentchange.replay"]
GROUPS = {
    "streamforge-main": MAIN_TOPIC,
    "streamforge-retry": "wiki.recentchange.retry",
    "streamforge-replay": "wiki.recentchange.replay",
}
ROOT = Path(__file__).resolve().parent.parent
REPLAY_SCRIPT = ROOT / "replay" / "replay.py"
REPLAY_LOG = ROOT / "replay" / "replay_log.jsonl"

app = FastAPI(title="StreamForge API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Kafka clients. The monitor consumer never subscribes, so it never joins a group.
admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
monitor = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "streamforge-api-monitor",
                    "enable.auto.commit": False})
kafka_lock = threading.Lock()
deserializer = AvroDeserializer(SchemaRegistryClient({"url": REGISTRY}))

# ---------- Prometheus metrics exposed by the API ----------
registry = CollectorRegistry()
LAG = Gauge("kafka_consumer_group_lag", "Messages not yet consumed",
            ["group", "topic", "partition"], registry=registry)
END = Gauge("kafka_topic_end_offset", "Log end offset", ["topic", "partition"], registry=registry)
DLQ_SIZE = Gauge("streamforge_dlq_messages", "Messages in the DLQ", registry=registry)
SCHEMA_VERSIONS = Gauge("streamforge_schema_versions", "Registered schema versions",
                        ["subject"], registry=registry)

# ---------- Tiny cache so dashboards polling every few seconds don't hammer Kafka ----------
_cache = {}


def cached(key, ttl, fn):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    value = fn()
    _cache[key] = (time.time(), value)
    return value


# ---------- Kafka helpers ----------
def end_offsets(topic):
    """{partition: (low, high)}. Call with kafka_lock held."""
    md = monitor.list_topics(topic, timeout=10).topics.get(topic)
    if md is None or md.error is not None:
        return {}
    return {p: monitor.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            for p in sorted(md.partitions)}


def committed_offsets(group, topic, partitions):
    req = ConsumerGroupTopicPartitions(group, [TopicPartition(topic, p) for p in partitions])
    res = admin.list_consumer_group_offsets([req])[group].result(timeout=10)
    return {tp.partition: tp.offset for tp in res.topic_partitions}


def group_info(group):
    try:
        d = admin.describe_consumer_groups([group])[group].result(timeout=10)
        return {"state": d.state.name, "members": len(d.members)}
    except Exception:
        return {"state": "UNKNOWN", "members": 0}


def compute_lag():
    groups = []
    with kafka_lock:
        for group, topic in GROUPS.items():
            ends = end_offsets(topic)
            try:
                committed = committed_offsets(group, topic, list(ends))
            except Exception:
                committed = {}
            parts = []
            for p, (lo, hi) in ends.items():
                cur = committed.get(p, -1001)
                if cur < 0:          # nothing committed yet: everything is still waiting
                    cur = lo
                parts.append({"partition": p, "committed": cur, "start": lo, "end": hi,
                              "lag": max(0, hi - cur)})
            groups.append({"group": group, "topic": topic, **group_info(group),
                           "total_lag": sum(x["lag"] for x in parts), "partitions": parts})
    return groups


def dlq_size():
    with kafka_lock:
        return sum(hi - lo for lo, hi in end_offsets(DLQ_TOPIC).values())


# ---------- Schema helpers ----------
def type_str(t):
    return t if isinstance(t, str) else json.dumps(t)


def diff_fields(prev, cur):
    if prev is None:
        return ["initial version"]
    out = []
    for name, f in cur.items():
        if name not in prev:
            out.append(f"added field '{name}' ({type_str(f['type'])})"
                       + (" with default" if "default" in f else ""))
    for name in prev:
        if name not in cur:
            out.append(f"removed field '{name}'")
    for name, f in cur.items():
        if name in prev and type_str(f["type"]) != type_str(prev[name]["type"]):
            out.append(f"changed '{name}': {type_str(prev[name]['type'])} -> {type_str(f['type'])}")
    return out or ["no field changes"]


def load_schemas():
    subjects = requests.get(f"{REGISTRY}/subjects", timeout=5).json()
    result = []
    for subject in subjects:
        versions = requests.get(f"{REGISTRY}/subjects/{subject}/versions", timeout=5).json()
        cfg = requests.get(f"{REGISTRY}/config/{subject}", timeout=5)
        if cfg.status_code != 200:
            cfg = requests.get(f"{REGISTRY}/config", timeout=5)
        compat = cfg.json().get("compatibilityLevel") if cfg.status_code == 200 else None

        entries, prev = [], None
        for v in versions:
            doc = requests.get(f"{REGISTRY}/subjects/{subject}/versions/{v}", timeout=5).json()
            fields = {f["name"]: f for f in json.loads(doc["schema"]).get("fields", [])}
            entries.append({
                "version": doc["version"],
                "id": doc["id"],
                "fields": [{"name": n, "type": type_str(f["type"]), "has_default": "default" in f}
                           for n, f in fields.items()],
                "changes": diff_fields(prev, fields),
            })
            prev = fields
        result.append({"subject": subject, "compatibility": compat, "versions": entries})
    return result


# ---------- DLQ helpers ----------
def preview(raw):
    sample = raw[:48]
    try:
        text = sample.decode("utf-8")
        if text.isprintable():
            return text
    except UnicodeDecodeError:
        pass
    return "hex:" + sample.hex()


def decode_payload(raw):
    if not raw:
        return {"decoded": None, "preview": ""}
    try:
        record = deserializer(raw, SerializationContext(MAIN_TOPIC, MessageField.VALUE))
        return {"decoded": record, "preview": None}
    except Exception:
        return {"decoded": None, "preview": preview(raw)}


def read_dlq(limit):
    """Read the newest messages of every DLQ partition with a throwaway consumer."""
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"api-dlq-{uuid.uuid4().hex[:8]}",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    messages = []
    try:
        md = c.list_topics(DLQ_TOPIC, timeout=10).topics[DLQ_TOPIC]
        assign, last = [], {}
        for p in sorted(md.partitions):
            lo, hi = c.get_watermark_offsets(TopicPartition(DLQ_TOPIC, p), timeout=10)
            if hi > lo:
                assign.append(TopicPartition(DLQ_TOPIC, p, max(lo, hi - limit)))
                last[p] = hi - 1
        if not assign:
            return messages
        c.assign(assign)
        idle = 0
        while last and idle < 5:
            m = c.poll(1.0)
            if m is None or m.error():
                idle += 1
                continue
            idle = 0
            h = {k: (v.decode("utf-8", "replace") if v else "") for k, v in (m.headers() or [])}
            messages.append({
                "partition": m.partition(), "offset": m.offset(),
                "timestamp_ms": m.timestamp()[1],
                "error_type": h.get("error_type"), "error_message": h.get("error_message"),
                "original_topic": h.get("original_topic"),
                "original_partition": h.get("original_partition"),
                "original_offset": h.get("original_offset"),
                "retry_count": h.get("retry_count"), "failed_at": h.get("failed_at"),
                "payload_bytes": len(m.value() or b""),
                **decode_payload(m.value()),
            })
            if m.offset() >= last.get(m.partition(), -1):
                last.pop(m.partition(), None)
    finally:
        c.close()
    return messages


# ---------- Endpoints ----------
@app.get("/api/health")
def health():
    status = {}
    try:
        with kafka_lock:
            monitor.list_topics(timeout=5)
        status["kafka"] = "up"
    except Exception as e:
        status["kafka"] = f"down: {e}"
    try:
        requests.get(f"{REGISTRY}/subjects", timeout=3).raise_for_status()
        status["registry"] = "up"
    except Exception as e:
        status["registry"] = f"down: {e}"
    try:
        requests.get(f"{PROMETHEUS}/-/ready", timeout=3).raise_for_status()
        status["prometheus"] = "up"
    except Exception as e:
        status["prometheus"] = f"down: {e}"
    return status


@app.get("/api/lag")
def lag():
    try:
        return {"groups": cached("lag", 4, compute_lag)}
    except Exception as e:
        raise HTTPException(502, f"Kafka not reachable: {e}")


@app.get("/api/topics")
def topics():
    def load():
        out = []
        with kafka_lock:
            for t in TOPICS:
                ends = end_offsets(t)
                out.append({"topic": t, "partitions": len(ends),
                            "messages": sum(hi - lo for lo, hi in ends.values())})
        return out
    try:
        return {"topics": cached("topics", 4, load)}
    except Exception as e:
        raise HTTPException(502, f"Kafka not reachable: {e}")


QUERIES = {
    "produced": "sum(rate(events_produced_total[1m]))",
    "processed": "sum(rate(events_processed_total[1m]))",
    "rejected": "sum(rate(events_rejected_total[1m]))",
    "retried": "sum(rate(events_retried_total[1m]))",
    "dlq": "sum(rate(events_dlq_total[1m]))",
}


def prom_range(query, start, end, step):
    r = requests.get(f"{PROMETHEUS}/api/v1/query_range", timeout=5,
                     params={"query": query, "start": start, "end": end, "step": step})
    r.raise_for_status()
    result = r.json()["data"]["result"]
    if not result:
        return {}
    return {int(float(t)): float(v) for t, v in result[0]["values"] if isfinite(float(v))}


@app.get("/api/throughput")
def throughput(minutes: int = 15):
    minutes = max(1, min(minutes, 180))
    end = int(time.time())
    start = end - minutes * 60
    step = max(5, minutes * 60 // 120)
    try:
        series = {name: prom_range(q, start, end, step) for name, q in QUERIES.items()}
    except Exception as e:
        return {"available": False, "error": f"Prometheus not reachable: {e}",
                "points": [], "current": {}}
    stamps = sorted(set().union(*[s.keys() for s in series.values()]))
    points = [{"t": t * 1000, **{n: round(series[n].get(t, 0.0), 3) for n in series}}
              for t in stamps]
    current = {n: points[-1][n] for n in series} if points else {}
    return {"available": True, "points": points, "current": current}


@app.get("/api/schemas")
def schemas():
    try:
        return {"registry": REGISTRY, "subjects": cached("schemas", 5, load_schemas)}
    except Exception as e:
        raise HTTPException(502, f"Schema Registry not reachable: {e}")


@app.get("/api/dlq")
def dlq(limit: int = 50):
    limit = max(1, min(limit, 200))
    try:
        def load():
            msgs = sorted(read_dlq(limit), key=lambda m: m["timestamp_ms"] or 0, reverse=True)[:limit]
            return {"total": dlq_size(), "shown": len(msgs),
                    "by_type": dict(Counter(m["error_type"] or "unknown" for m in msgs)),
                    "messages": msgs}
        return cached(f"dlq-{limit}", 5, load)
    except Exception as e:
        raise HTTPException(502, f"Could not read the DLQ: {e}")


# ---------- Replay ----------
class ReplayRequest(BaseModel):
    mode: Literal["last_minutes", "time_range", "offsets", "all", "dlq"]
    last_minutes: Optional[float] = Field(None, gt=0, le=10080)
    from_time: Optional[str] = Field(None, pattern=r"^[0-9T:\-\.\+Z]{10,40}$")
    to_time: Optional[str] = Field(None, pattern=r"^[0-9T:\-\.\+Z]{10,40}$")
    partition: Optional[int] = Field(None, ge=0, le=64)
    from_offset: Optional[int] = Field(None, ge=0)
    to_offset: Optional[int] = Field(None, ge=0)
    wiki: Optional[str] = Field(None, pattern=r"^[A-Za-z0-9_\-]{1,40}$")
    error_type: Optional[str] = Field(None, pattern=r"^[a-z_]{1,40}$")
    reason: str = Field("", max_length=200)
    dry_run: bool = False


def build_command(r):
    cmd = [sys.executable, str(REPLAY_SCRIPT), "--yes", "--operator", "console"]
    if r.reason:
        cmd.append(f"--reason={r.reason}")
    if r.dry_run:
        cmd.append("--dry-run")
    if r.wiki:
        cmd.append(f"--wiki={r.wiki}")
    if r.mode == "last_minutes":
        if not r.last_minutes:
            raise HTTPException(422, "last_minutes is required")
        cmd.append(f"--last-minutes={r.last_minutes}")
    elif r.mode == "time_range":
        if not (r.from_time or r.to_time):
            raise HTTPException(422, "give a start time and/or an end time")
        if r.from_time:
            cmd.append(f"--from-time={r.from_time}")
        if r.to_time:
            cmd.append(f"--to-time={r.to_time}")
    elif r.mode == "offsets":
        if r.partition is None or r.from_offset is None:
            raise HTTPException(422, "partition and from_offset are required")
        cmd += [f"--partition={r.partition}", f"--from-offset={r.from_offset}"]
        if r.to_offset is not None:
            cmd.append(f"--to-offset={r.to_offset}")
    elif r.mode == "all":
        cmd.append("--all")
    else:  # dlq: send DLQ messages back to the main topic
        cmd += [f"--source-topic={DLQ_TOPIC}", f"--target-topic={MAIN_TOPIC}", "--all"]
        if r.error_type:
            cmd.append(f"--error-type={r.error_type}")
    return cmd


@app.post("/api/replay")
def trigger_replay(req: ReplayRequest):
    cmd = build_command(req)
    env = {**os.environ, "PYTHONIOENCODING": "utf-8"}
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8",
                              errors="replace", timeout=300, cwd=str(ROOT), env=env)
    except subprocess.TimeoutExpired:
        raise HTTPException(504, "Replay took longer than 5 minutes. See replay/replay_log.jsonl")
    lines = proc.stdout.splitlines()
    result = next((x for x in lines if x.startswith("RESULT:")), None)
    header = next((x for x in lines if x.startswith("Replay ")), "")
    return {"ok": proc.returncode == 0,
            "replay_id": header.split()[1] if header else None,
            "result": result,
            "output": proc.stdout[-3000:],
            "error": proc.stderr[-1500:] if proc.returncode else ""}


@app.get("/api/replays")
def replays(limit: int = 20):
    if not REPLAY_LOG.exists():
        return {"replays": []}
    out = []
    for line in reversed(REPLAY_LOG.read_text(encoding="utf-8").splitlines()[-limit:]):
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    return {"replays": out}


# ---------- Prometheus scrape endpoint ----------
@app.get("/metrics")
def metrics():
    try:
        for g in cached("lag", 4, compute_lag):
            for p in g["partitions"]:
                LAG.labels(g["group"], g["topic"], str(p["partition"])).set(p["lag"])
                END.labels(g["topic"], str(p["partition"])).set(p["end"])
        DLQ_SIZE.set(dlq_size())
        for s in cached("schemas", 10, load_schemas):
            SCHEMA_VERSIONS.labels(s["subject"]).set(len(s["versions"]))
    except Exception as e:
        print(f"metrics refresh failed: {e}")
    return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)