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
