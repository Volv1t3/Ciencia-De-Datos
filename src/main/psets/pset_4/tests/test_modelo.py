"""Offline artifact regression; this does not replace labeled event-metric reproduction."""
import json
from pathlib import Path
import numpy as np
import pandas as pd
import mlflow.sklearn
from fastapi.testclient import TestClient
from api.main import create_app
from api.services.fallback import load_fallback
from test_api import Loader
FIXTURES = Path(__file__).parent / 'fixtures'

def test_exported_champion_reproduces_saved_predictions():
    reference = json.loads((FIXTURES/'prediction_regression.json').read_text())
    model = mlflow.sklearn.load_model(str(FIXTURES/'champion'))
    estimator = model.named_steps['modelo']
    assert estimator.get_params()['device'] == 'cuda'
    estimator.get_booster().set_param({'device': 'cpu'})
    assert len(model.feature_names_in_) == 419
    probabilities = model.predict_proba(pd.DataFrame(reference['inputs']))[:,1]
    np.testing.assert_allclose(probabilities, reference['probabilities'], atol=reference['atol'], rtol=0)

def test_real_pset3_baseline_on_model_loading_failure():
    reference=json.loads((FIXTURES/'prediction_regression.json').read_text())
    baseline=load_fallback(str(Path(__file__).parents[1]/'src/res/models/fallback'))
    assert baseline is not None
    loader=Loader()
    loader.fail=True
    with TestClient(create_app(loader, fallback=baseline)) as client:
        response=client.post('/predecir',json=reference['inputs'][0])
        assert response.status_code==200
        assert response.json()['fallback'] is True
        assert client.get('/modelo').json()['alias']=='fallback'
        assert client.get('/salud').json()['inferencia_disponible']
        assert response.json()['run_id']=='bab0adc8e85941178b24ca9269306ce4'
        expected=baseline.pipeline.predict_proba(pd.DataFrame([reference['inputs'][0]],columns=baseline.columns))[0,1]
        assert response.json()['probabilidad']==expected

def test_force_fallback_switch(monkeypatch):
    monkeypatch.setenv('FORCE_FALLBACK','true')
    baseline=load_fallback(str(Path(__file__).parents[1]/'src/res/models/fallback'))
    reference=json.loads((FIXTURES/'prediction_regression.json').read_text())
    with TestClient(create_app(Loader(),fallback=baseline)) as client:
        result=client.post('/predecir',json=reference['inputs'][0]).json()
        assert result['fallback'] is True
        assert result['version_modelo']==baseline.version

def test_fixed_labeled_histories_reproduce_event_pr_auc():
    """Use the same event definition and complete test-window disk histories as PSet 3."""
    import hashlib
    import sys
    fixture = FIXTURES / 'labeled_histories.parquet'
    reference = json.loads((FIXTURES / 'labeled_reference.json').read_text())
    assert hashlib.sha256(fixture.read_bytes()).hexdigest() == reference['dataset_sha256']
    frame = pd.read_parquet(fixture)
    assert not frame.duplicated(['SSD_KEY', 'OBSERVATION_DATE']).any()
    assert set(frame.TARGET_30D.unique()) == {0., 1.}
    model = mlflow.sklearn.load_model(str(FIXTURES / 'champion'))
    columns = list(model.feature_names_in_)
    assert len(columns) == 419
    scores = model.predict_proba(frame[columns])[:, 1]
    sys.path.insert(0, str(Path(__file__).parents[1] / 'src/main/python/training'))
    from src import pipeline as pl
    curve = pl.curva_evento(frame.SSD_KEY, frame.OBSERVATION_DATE, frame.DAYS_TO_FAILURE, scores)
    assert curve.eventos == reference['events'] > 0
    np.testing.assert_allclose(curve.pr_auc, reference['value'],
                               atol=reference['atol'], rtol=reference['rtol'])


def test_all_fixed_histories_pass_api_signature_and_domain_validation():
    from api.models.signature import build_schema
    signature=json.loads((FIXTURES / 'champion_signature.json').read_text())
    schema=build_schema(signature)
    frame=pd.read_parquet(FIXTURES / 'labeled_histories.parquet')
    columns=list(schema.model_fields)
    rows=frame[columns].astype(object).where(frame[columns].notna(),None).to_dict('records')
    assert any(row['R_1_MEAN_SHIFT_7D'] is None for row in rows)
    for row in rows:
        schema.model_validate(row)
