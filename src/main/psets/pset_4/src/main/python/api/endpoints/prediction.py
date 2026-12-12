import logging
from time import perf_counter
from operational.logging import bind_context
from api.audit.records import record
from uuid import uuid4
from fastapi import APIRouter, Body, Header, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError
from api.errors.messages import MODEL_UNAVAILABLE, INFERENCE_FAILED
from api.models.prediction import PredictionResponse
from api.models.simulation import SimulationContext
from api.metrics.quality import observe_errors
from api.services.inference import predict_probability
router = APIRouter()

@router.post("/predecir", response_model=PredictionResponse)
def predecir(request: Request, payload: dict = Body(...),
             simulation_context: str | None = Header(None, alias="X-Simulation-Context"),
             expected_version: str | None = Header(None, alias="X-Model-Version"),
             expected_run: str | None = Header(None, alias="X-Model-Run-ID")):
    started = perf_counter()
    snapshot = request.app.state.registry.current
    fallback = request.app.state.fallback if (snapshot is None or request.app.state.force_fallback) else None
    if request.app.state.force_fallback and fallback is None:
        raise HTTPException(503, "El respaldo solicitado no está disponible.")
    if fallback is not None:
        snapshot = fallback
    if snapshot is None:
        raise HTTPException(503, MODEL_UNAVAILABLE)
    if ((expected_version is not None and expected_version != snapshot.version)
            or (expected_run is not None and expected_run != snapshot.run_id)):
        raise HTTPException(409, "La versión del modelo cambió durante la simulación.")
    simulation = None
    if simulation_context is not None:
        if len(simulation_context) > 2048:
            raise HTTPException(422, "Contexto de simulación demasiado grande.")
        try:
            simulation = SimulationContext.model_validate_json(simulation_context).model_dump(mode="json")
        except ValidationError as error:
            errors=[{**e,"loc":("header","X-Simulation-Context",*e["loc"])} for e in error.errors()]
            raise RequestValidationError(errors) from error
    try:
        validated = snapshot.schema.model_validate(payload)
    except ValidationError as error:
        observe_errors(error.errors(), snapshot.columns)
        errors = [{**e, "loc": ("body", *e["loc"])} for e in error.errors()]
        raise RequestValidationError(errors) from error
    try:
        probability = predict_probability(snapshot, validated)
    except Exception as error:
        logging.getLogger("pset4.api.prediction").exception("Fallo de inferencia")
        raise HTTPException(503, INFERENCE_FAILED) from error
    decision = probability >= snapshot.threshold
    output = {"id_prediccion": str(uuid4()), "probabilidad": probability,
            "decision": decision, "accion": "alerta_preventiva_revision_y_migracion" if decision else "operacion_normal",
            "version_modelo": snapshot.version, "run_id": snapshot.run_id,
            "umbral": snapshot.threshold, "fallback": fallback is not None,
            "nombre_fallback": fallback.name if fallback else None}

    # Validate serialization before durable append; no successful prediction without audit.
    response = PredictionResponse.model_validate(output)
    try:
        with bind_context(prediction_id=output["id_prediccion"], model_version=snapshot.version, run_id=snapshot.run_id):
            request.app.state.outbox.append(record(validated.model_dump(), response.model_dump(mode="json"),
                                                  (perf_counter() - started) * 1000,
                                                  model={"nombre": snapshot.name, "alias": snapshot.alias,
                                                         "dataset_sha256": snapshot.dataset_sha256}, simulation=simulation))
    except Exception as error:
        logging.getLogger("pset4.api.prediction").error("Audit spool unavailable (%s)", type(error).__name__)
        raise HTTPException(503, "No se pudo guardar la auditoría de la predicción.") from error
    return response
