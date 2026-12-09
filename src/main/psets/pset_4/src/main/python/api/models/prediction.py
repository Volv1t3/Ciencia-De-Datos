"""Contrato público de la respuesta de inferencia."""
from typing import Literal
from uuid import UUID
from pydantic import BaseModel, ConfigDict, Field

class PredictionResponse(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    id_prediccion: UUID
    probabilidad: float = Field(ge=0, le=1)
    decision: bool
    accion: Literal["alerta_preventiva_revision_y_migracion", "operacion_normal"]
    version_modelo: str
    run_id: str
    umbral: float = Field(ge=0, le=1)
    fallback: bool = False
    nombre_fallback: str | None = None
