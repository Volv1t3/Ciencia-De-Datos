"""Prueba de humo ejecutada dentro del contenedor CPU de la API."""
import math
import os

import mlflow
import pandas as pd

from api.services.loader import Loader

loader = Loader()
alias = os.getenv('SMOKE_ALIAS', 'challenger')
original = loader.client.get_model_version_by_alias(loader.name, 'champion')
version = loader.client.get_model_version_by_alias(loader.name, alias)
uri = f'models:/{loader.name}/{version.version}'
baseline = mlflow.models.get_model_info(f'models:/{loader.name}/{original.version}').signature
info = mlflow.models.get_model_info(uri)
assert len(info.signature.inputs.inputs) == 419 and info.signature == baseline
example = mlflow.models.Model.load(uri).load_input_example(uri)
frame = pd.DataFrame(example).loc[:, info.signature.inputs.input_names()]
model = mlflow.sklearn.load_model(uri)
estimator = model.named_steps['modelo']
device = estimator.get_params().get('device')
assert device and device.startswith('cuda'), f'El modelo registrado declara device={device}'
estimator.get_booster().set_param({'device': 'cpu'})
scores = model.predict_proba(frame)[:, 1]
assert len(scores) and all(math.isfinite(p) and 0 <= p <= 1 for p in scores)
print(f'CUDA → CPU: {loader.name}/{version.version}, {version.run_id}, firma preservada, {len(scores)} scores válidos')
