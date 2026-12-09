from fastapi import APIRouter, HTTPException, Request
from api.errors.messages import MODEL_UNAVAILABLE
router = APIRouter()

@router.get("/salud")
def salud(request: Request):
    registry = request.app.state.registry
    fallback = request.app.state.fallback
    fallback_active = request.app.state.force_fallback or registry.current is None
    return {"estado": "degradado" if registry.reload_failed else "disponible",
            "modelo_cargado": registry.current is not None,
            "recarga_fallida": registry.reload_failed,
            "fallback_disponible": request.app.state.fallback is not None,
            "fallback_activo": fallback.name if fallback_active and fallback else None,
            "fallback_forzado": request.app.state.force_fallback,
            "inferencia_disponible": (request.app.state.fallback is not None
                if request.app.state.force_fallback else
                registry.current is not None or request.app.state.fallback is not None)}

@router.get("/modelo")
def modelo(request: Request):
    current = request.app.state.registry.current
    using_fallback = request.app.state.force_fallback or current is None
    if using_fallback:
        current = request.app.state.fallback
    if current is None:
        raise HTTPException(503, MODEL_UNAVAILABLE)
    return {"nombre": current.name, "version": current.version, "alias": current.alias,
            "run_id": current.run_id, "umbral": current.threshold, "fallback": using_fallback}


@router.get("/modelo/contrato")
def contrato(request: Request):
    current=request.app.state.registry.current
    if request.app.state.force_fallback or current is None:
        current=request.app.state.fallback
    if current is None:
        raise HTTPException(503, MODEL_UNAVAILABLE)
    return {**modelo(request), "columns": list(current.columns),
            "input_schema": current.schema.model_json_schema(), "dataset_sha256":current.dataset_sha256}
