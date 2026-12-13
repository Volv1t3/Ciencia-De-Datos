"""Load an independently exported, fitted PSet 3 baseline. Never invent a prior."""
import json
import logging
import math
from pathlib import Path
from api.models.signature import build_schema
from api.models.snapshot import Snapshot

def load_fallback(directory):
    if not directory:
        return None
    try:
        import mlflow.sklearn
        path = Path(directory)
        metadata = json.loads((path / "fallback.json").read_text())
        threshold = float(metadata["threshold"])
        if not math.isfinite(threshold) or not 0 <= threshold <= 1:
            raise ValueError("Umbral de respaldo inválido")
        model = mlflow.sklearn.load_model(str(path / "model"))
        if list(model.classes_) != [0, 1]:
            raise ValueError("Orden de clases del respaldo incompatible")
        return Snapshot(metadata["name"], "fallback", metadata["version"], metadata["run_id"],
                        threshold, model, build_schema(metadata["signature"]),
                        tuple(c["name"] for c in metadata["signature"]),
                        dataset_sha256=metadata.get("dataset_sha256"))
    except Exception as error:
        logging.getLogger("pset4.api.fallback").error("Fallback unavailable (%s)", type(error).__name__)
        return None
