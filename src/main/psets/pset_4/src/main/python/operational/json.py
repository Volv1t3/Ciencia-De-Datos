"""Canonical JSON encoding shared by transaction publication and ingestion."""
import json

def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False)
