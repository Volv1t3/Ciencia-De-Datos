"""Domain limits derived from the canonical MC1 OBT, not sample extrema."""
import re


def feature_constraints(name: str) -> dict:
    """Keep float wire types from MLflow while enforcing integral counts/flags."""
    if name == "DAYS_SINCE_FIRST_SEEN":
        return {"ge": 0, "multiple_of": 1,
                "description": "Edad observada en días completos; PSet 3 datos.py."}
    if re.fullmatch(r"[RN]_\d+_MEAN(?:_SHIFT)?_VALID_(7|14|30)D", name):
        return {"ge": 0, "le": 1, "multiple_of": 1,
                "description": "Bandera numérica de validez: 0 o 1; OBT MC1."}
    count = re.fullmatch(r"[RN]_\d+_(?:PREV_)?COUNT_(7|14|30)D", name)
    if count:
        return {"ge": 0, "le": int(count[1]), "multiple_of": 1,
                "description": "Días con medición no nula dentro de la ventana."}
    return {}


def nullable_measurement(name: str) -> bool:
    """OBT raw values/means/shifts can be absent; column presence is still mandatory."""
    return re.fullmatch(r"[RN]_\d+(?:_MEAN_(?:7|14|30)D|_MEAN_SHIFT_(?:7|14|30)D)?", name) is not None
