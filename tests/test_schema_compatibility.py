"""Schema evolution rules of the registry under BACKWARD and FULL compatibility."""
import copy
import json

import pytest
import requests

from helpers import MAIN_SUBJECT, REGISTRY, ROOT, SR_HEADERS

# A small schema with one field that has a default ('note') and others that do not.
BASE = {
    "type": "record", "name": "Event", "namespace": "itest",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "title", "type": "string"},
        {"name": "user", "type": "string"},
        {"name": "note", "type": "string", "default": ""},
    ],
}


def add_optional_field(s):
    s["fields"].append({"name": "comment", "type": ["null", "string"], "default": None})
    return s


def add_required_field(s):
    s["fields"].append({"name": "comment", "type": "string"})
    return s


def remove_required_field(s):
    s["fields"] = [f for f in s["fields"] if f["name"] != "user"]
    return s


def remove_field_with_default(s):
    s["fields"] = [f for f in s["fields"] if f["name"] != "note"]
    return s


def change_field_type(s):
    s["fields"][1]["type"] = "int"      # title: string -> int
    return s


# (name, change, accepted under BACKWARD, accepted under FULL)
CASES = [
    ("add_optional_field", add_optional_field, True, True),
    ("add_required_field", add_required_field, False, False),
    ("remove_required_field", remove_required_field, True, False),
    ("remove_field_with_default", remove_field_with_default, True, True),
    ("change_field_type", change_field_type, False, False),
]


@pytest.mark.parametrize("mode", ["BACKWARD", "FULL"])
@pytest.mark.parametrize("name,change,ok_backward,ok_full", CASES, ids=[c[0] for c in CASES])
def test_evolution_rules(subject_factory, mode, name, change, ok_backward, ok_full):
    expected_ok = ok_backward if mode == "BACKWARD" else ok_full
    subject = subject_factory(mode)
    candidate = json.dumps(change(copy.deepcopy(BASE)))
    body = {"schema": candidate, "schemaType": "AVRO"}

    # 1. Dry-run check: does the registry consider it compatible?
    r = requests.post(f"{REGISTRY}/compatibility/subjects/{subject}/versions/latest",
                      headers=SR_HEADERS, json=body, timeout=10)
    assert r.status_code == 200, r.text
    assert r.json()["is_compatible"] is expected_ok

    # 2. Real registration: accepted (200) or rejected (409)
    r = requests.post(f"{REGISTRY}/subjects/{subject}/versions",
                      headers=SR_HEADERS, json=body, timeout=10)
    assert r.status_code == (200 if expected_ok else 409), r.text

    # 3. A rejected schema must not be stored
    versions = requests.get(f"{REGISTRY}/subjects/{subject}/versions", timeout=10).json()
    assert versions == ([1, 2] if expected_ok else [1])


def test_real_subject_uses_backward_compatibility(registry_up):
    r = requests.get(f"{REGISTRY}/config/{MAIN_SUBJECT}", timeout=10)
    assert r.status_code == 200, "run scripts/register_schema.py first"
    assert r.json()["compatibilityLevel"] == "BACKWARD"


def test_real_subject_rejects_breaking_change(registry_up):
    schema = json.loads((ROOT / "schemas" / "recentchange.avsc").read_text(encoding="utf-8"))
    for field in schema["fields"]:
        if field["name"] == "user":
            field["type"] = "int"        # string -> int breaks old data
    r = requests.post(f"{REGISTRY}/compatibility/subjects/{MAIN_SUBJECT}/versions/latest",
                      headers=SR_HEADERS, json={"schema": json.dumps(schema), "schemaType": "AVRO"},
                      timeout=10)
    assert r.status_code == 200, r.text
    assert r.json()["is_compatible"] is False