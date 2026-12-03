"""Execute the complete fitted training pipeline exactly once."""
import math
import pandas as pd
from api.models.snapshot import Snapshot
from pydantic import BaseModel

def predict_probability(snapshot: Snapshot, validated: BaseModel) -> float:
    frame = pd.DataFrame([validated.model_dump()], columns=snapshot.columns)
    probability = float(snapshot.pipeline.predict_proba(frame)[0, 1])
    if not math.isfinite(probability) or not 0 <= probability <= 1:
        raise ValueError("Probabilidad inválida")
    return probability
