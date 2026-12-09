import math
import os
import mlflow
from mlflow import MlflowClient
from api.models.signature import build_schema
from api.models.snapshot import Snapshot

class Loader:
    def __init__(self):
        mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://172.28.230.10:5050"))
        mlflow.set_registry_uri(os.getenv("MLFLOW_REGISTRY_URI", "http://172.28.230.10:5050"))
        self.client = MlflowClient()
        uri = os.getenv("MODEL_URI", "models:/ssd-failure-modelo@champion")
        if not uri.startswith("models:/") or "@" not in uri:
            raise ValueError("MODEL_URI debe usar models:/nombre@alias")
        self.name, self.alias = uri[len("models:/"):].split("@", 1)

    def load(self, current: Snapshot | None) -> Snapshot:
        version = self.client.get_model_version_by_alias(self.name, self.alias)
        if current and current.version == str(version.version):
            return current
        uri = f"models:/{self.name}/{version.version}"
        info = mlflow.models.get_model_info(uri)
        schema = build_schema(info.signature.inputs.to_dict())
        run = self.client.get_run(version.run_id)
        threshold = float(run.data.metrics["tau_operacion"])
        if not math.isfinite(threshold) or not 0 <= threshold <= 1:
            raise ValueError("tau_operacion inválido")
        pipeline = mlflow.sklearn.load_model(uri)
        if not hasattr(pipeline, "predict_proba"):
            raise ValueError("El artefacto debe incluir el pipeline clasificador completo")
        estimator = getattr(pipeline, 'named_steps', {}).get('modelo')
        if hasattr(estimator, 'get_booster'):
            # Cambiar solo el dispositivo del booster evita reenviar scale_pos_weight="balanced".
            estimator.get_booster().set_param({'device': 'cpu'})
        columns = tuple(schema.model_fields)
        if tuple(pipeline.feature_names_in_) != columns:
            raise ValueError("La firma no coincide con las features del pipeline")
        if list(pipeline.classes_) != [0, 1]:
            raise ValueError("Orden de clases incompatible")
        return Snapshot(self.name, self.alias, str(version.version), version.run_id,
                        threshold, pipeline, schema, columns,
                        dataset_sha256=run.data.params.get("datos_sha256"))
