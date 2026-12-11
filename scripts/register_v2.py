"""Register a BACKWARD-compatible v2 schema: adds an optional 'comment' field."""
import json
from pathlib import Path

import requests

REGISTRY = "http://localhost:18081"
SUBJECT = "wiki.recentchange-value"
HEADERS = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
SCHEMAS = Path(__file__).resolve().parent.parent / "schemas"

schema = json.loads((SCHEMAS / "recentchange.avsc").read_text(encoding="utf-8"))
schema["fields"].append({"name": "comment", "type": ["null", "string"], "default": None,
                         "doc": "Edit summary (added in v2)"})
(SCHEMAS / "recentchange_v2.avsc").write_text(json.dumps(schema, indent=2), encoding="utf-8")

r = requests.post(f"{REGISTRY}/subjects/{SUBJECT}/versions", headers=HEADERS,
                  json={"schema": json.dumps(schema), "schemaType": "AVRO"})
print("Status:", r.status_code, r.json())