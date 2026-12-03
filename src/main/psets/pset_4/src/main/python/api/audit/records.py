from datetime import datetime, timezone
from operational.logging import current_context


def record(inputs, output, latency_ms, model=None, simulation=None):
    """API transaction envelope. Hashing/deduplication belongs to Kestra ingestion."""
    return {"schema_version": 1, "timestamp": datetime.now(timezone.utc).isoformat(),
            "inputs": inputs, "output": output, "latency_ms": latency_ms,
            "model": model or {}, "mdc": current_context(), "simulation": simulation or {}}
