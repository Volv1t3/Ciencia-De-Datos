"""Pydantic contract from MLflow's input signature; no guessed feature bounds."""
from typing import Any
from api.models.domain import feature_constraints, nullable_measurement
from pydantic import ConfigDict, Field, create_model
from api.preprocessing.configuration import COLUMNAS_PROHIBIDAS

TYPES = {"double": float, "float": float, "integer": int, "long": int,
         "boolean": bool, "string": str}

def build_schema(signature: list[dict[str, Any]]):
    fields = {}
    for column in signature:
        name = column.get("name")
        if not name or name in COLUMNAS_PROHIBIDAS or column.get("type") not in TYPES:
            raise ValueError("Firma no soportada o contiene fuga de información")
        if name in fields:
            raise ValueError("Columnas duplicadas")
        kind = TYPES[column["type"]]
        # Required in MLflow means column presence. OBT measurements retain legitimate NaN as JSON null.
        nullable = not column.get("required", True) or (kind is float and nullable_measurement(name))
        fields[name] = (kind | None if nullable else kind,
                        Field(..., **feature_constraints(name)))
    if not fields:
        raise ValueError("Firma vacía")
    return create_model("EntradaModelo", __config__=ConfigDict(strict=True, extra="forbid", allow_inf_nan=False), **fields)
