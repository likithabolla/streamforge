"""Register the RecentChange Avro schema and enforce BACKWARD compatibility."""
import json
from pathlib import Path

import requests

REGISTRY = "http://localhost:18081"
SUBJECT = "wiki.recentchange-value"
HEADERS = {"Content-Type": "application/vnd.schemaregistry.v1+json"}

schema_path = Path(__file__).resolve().parent.parent / "schemas" / "recentchange.avsc"
schema_str = schema_path.read_text(encoding="utf-8")
json.loads(schema_str)  # fail fast if the file is not valid JSON

# 1. Global default compatibility
r = requests.put(f"{REGISTRY}/config", headers=HEADERS,
                 json={"compatibility": "BACKWARD"})
r.raise_for_status()
print("Global compatibility:", r.json())

# 2. Per-subject compatibility
r = requests.put(f"{REGISTRY}/config/{SUBJECT}", headers=HEADERS,
                 json={"compatibility": "BACKWARD"})
r.raise_for_status()
print("Subject compatibility:", r.json())

# 3. Register the schema
r = requests.post(f"{REGISTRY}/subjects/{SUBJECT}/versions", headers=HEADERS,
                  json={"schema": schema_str, "schemaType": "AVRO"})
r.raise_for_status()
print("Registered schema id:", r.json())

# 4. Verify
print("\nSubjects:", requests.get(f"{REGISTRY}/subjects").json())
latest = requests.get(f"{REGISTRY}/subjects/{SUBJECT}/versions/latest").json()
print("Latest version:", latest["version"], "| id:", latest["id"])
print("Compatibility:", requests.get(f"{REGISTRY}/config/{SUBJECT}").json())