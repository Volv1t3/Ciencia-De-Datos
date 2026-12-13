from fastapi.testclient import TestClient
from api.main import create_app
from api.models.snapshot import Snapshot
from api.models.signature import build_schema
from test_api import Loader, Pipeline

class ScoredPipeline(Pipeline):
    def __init__(self, probability):
        self.probability = probability
    def predict_proba(self, frame):
        import numpy as np
        return np.array([[1-self.probability, self.probability]])

def test_at_threshold_requires_preventive_human_review():
    loader = Loader()
    old = loader.load
    def load(current):
        s = old(current)
        return Snapshot(s.name,s.alias,s.version,s.run_id,s.threshold,ScoredPipeline(s.threshold),s.schema,s.columns)
    loader.load = load
    with TestClient(create_app(loader)) as c:
        response = c.post('/predecir',json={'R_198':1.}).json()
        assert response['decision'] is True
        assert response['accion'] == 'alerta_preventiva_revision_y_migracion'
        assert response['fallback'] is False

def test_below_threshold_keeps_normal_operation():
    loader = Loader()
    old = loader.load
    def load(current):
        s = old(current)
        return Snapshot(s.name,s.alias,s.version,s.run_id,s.threshold,ScoredPipeline(0.1),s.schema,s.columns)
    loader.load = load
    with TestClient(create_app(loader)) as c:
        response=c.post('/predecir',json={'R_198':1.}).json()
        assert response['decision'] is False
        assert response['accion']=='operacion_normal'


# --- Comportamiento del champion v5 real sobre el fixture etiquetado -----------------------------
# No son pruebas de desempeño: comprueban dos direcciones que el negocio da por hechas.
# El fixture tiene 662 filas de 32 SSD de noviembre de 2019 (ver tests/fixtures/README.md).
from pathlib import Path

import mlflow.sklearn
import numpy as np
import pandas as pd
import pytest

FIXTURES = Path(__file__).parent / 'fixtures'
# Valor del día y medias móviles; _COUNT_/_VALID_ son cobertura y _MEAN_SHIFT_ es tasa de cambio.
COUNTERS = [f'R_{n}{suffix}' for n in (198, 197) for suffix in ('', '_MEAN_7D', '_MEAN_14D', '_MEAN_30D')]


@pytest.fixture(scope='module')
def champion():
    model = mlflow.sklearn.load_model(str(FIXTURES / 'champion'))
    model.named_steps['modelo'].get_booster().set_param({'device': 'cpu'})
    return model


@pytest.fixture(scope='module')
def histories():
    return pd.read_parquet(FIXTURES / 'labeled_histories.parquet')


def test_more_reallocated_sectors_do_not_lower_failure_probability(champion, histories):
    columns = list(champion.feature_names_in_)
    assert set(COUNTERS) <= set(columns)
    # Máximo de referencia: el mayor valor observado en el fixture real para cada contador.
    # En el fixture R_198 llega a 1 y R_197 es 0 en las 662 filas, así que solo R_198 cambia de verdad.
    reference_max = histories[COUNTERS].max()
    assert (reference_max[[c for c in COUNTERS if c.startswith('R_198')]] > 0).all()
    row = histories.sort_values(['SSD_KEY', 'OBSERVATION_DATE']).iloc[[0]][columns]
    high, zero = row.copy(), row.copy()
    for name in COUNTERS:
        high[name] = np.float32(reference_max[name])
        zero[name] = np.float32(0)
    p_high, p_zero = champion.predict_proba(pd.concat([high, zero]))[:, 1]
    assert p_high >= p_zero, (p_high, p_zero)


def test_failing_disks_score_at_least_as_high_as_healthy_in_median(champion, histories):
    scores = champion.predict_proba(histories[list(champion.feature_names_in_)])[:, 1]
    positive = np.median(scores[histories.TARGET_30D.to_numpy() == 1])
    negative = np.median(scores[histories.TARGET_30D.to_numpy() == 0])
    assert positive >= negative, (positive, negative)
