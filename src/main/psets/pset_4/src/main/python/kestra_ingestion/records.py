"""Deduplication key computation belongs exclusively to the Kestra consumer."""
from datetime import datetime
import hashlib
import math
from uuid import UUID
from operational.json import canonical_json


def prepare_record(record):
    if not isinstance(record.get("inputs"), dict) or not isinstance(record.get("output"), dict):
        raise ValueError("Invalid transaction envelope")
    output = record["output"]
    UUID(output["id_prediccion"])
    timestamp = datetime.fromisoformat(record["timestamp"])
    if timestamp.utcoffset() is None:
        raise ValueError("Timestamp must have timezone")
    for key in ("probabilidad", "umbral"):
        value = output[key]
        if isinstance(value, bool) or not math.isfinite(value) or not 0 <= value <= 1:
            raise ValueError("Invalid probability or threshold")
    if not isinstance(output["decision"], bool) or not isinstance(output["fallback"], bool):
        raise ValueError("Invalid classification flags")
    if not math.isfinite(record["latency_ms"]) or record["latency_ms"] < 0:
        raise ValueError("Invalid latency")
    # Recompute, including for legacy files which already contain a producer hash.
    return {**record, "idempotency_key": hashlib.sha256(canonical_json(record["inputs"]).encode()).hexdigest()}
