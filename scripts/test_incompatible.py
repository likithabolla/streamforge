"""Try to register a BREAKING schema. The registry should reject it (HTTP 409)."""
import json
import requests

REGISTRY = "http://localhost:18081"
SUBJECT = "wiki.recentchange-value"
HEADERS = {"Content-Type": "application/vnd.schemaregistry.v1+json"}

# 'user' changed from string to int, which is a breaking change
bad_schema = {
    "type": "record", "name": "RecentChange", "namespace": "com.streamforge.events",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "type", "type": "string"},
        {"name": "namespace", "type": "int"},
        {"name": "title", "type": "string"},
        {"name": "user", "type": "int"},
        {"name": "bot", "type": "boolean"},
        {"name": "wiki", "type": "string"},
        {"name": "timestamp", "type": "long"},
    ],
}

r = requests.post(f"{REGISTRY}/subjects/{SUBJECT}/versions", headers=HEADERS,
                  json={"schema": json.dumps(bad_schema), "schemaType": "AVRO"})
print("Status:", r.status_code)   # expect 409
print(r.json())