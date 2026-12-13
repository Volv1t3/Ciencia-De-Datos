from datetime import date
import json
from pathlib import Path

import numpy as np
import pandas as pd
from fastapi.testclient import TestClient

from api.main import create_app
from api.services.fallback import load_fallback
from retraining.etica import age_groups, ethics_policy, withdrawal
from retraining.negocio import business_table, evaluate_rule
from retraining.reentrenar import attempt_store, record_review
from retraining.respaldo import export_rule
from simulacion.metrics import evaluate_histories
from simulacion.storage import Store
from test_api import Loader


FIXTURES = Path(__file__).parent / 'fixtures'


def test_retirement_needs_supported_runs_and_evidence_after_retraining():
    criteria = ethics_policy()['retirada']
    records = [{'batch_id': i, 'eventos': 24, 'filas': 600, 'diferencia_costo_vs_regla': 1,
                'recall_evento': .01, 'fraccion_edad_faltante': .1, 'champion_reentrenado': i > 1}
               for i in range(1, 4)]
    result = withdrawal(records, criteria)
    assert all(item['recomienda_accion'] for item in result.values())
    assert result['costo_vs_regla_posreentrenamiento']['batches'] == [2, 3]
    assert result['costo_vs_regla_posreentrenamiento']['observaciones'][0]['violates'] is None
    records[1].update(eventos=19, filas=499)
    assert all(not item['recomienda_accion'] for item in withdrawal(records, criteria).values())


def test_business_cost_increments_do_not_reopen_existing_episodes():
    records = pd.DataFrame({
        'SSD_KEY': ['x', 'y', 'x', 'y'], 'BATCH_ID': [1, 1, 2, 2],
        'OBSERVATION_DATE': pd.to_datetime(['2019-11-01', '2019-11-01', '2019-11-05', '2019-11-05']),
        'DAYS_TO_FAILURE': [10., np.nan, 6., np.nan], 'TARGET_30D': [1., 0., 1., 0.],
        'PROBABILIDAD': [.9, .9, .9, .9], 'R_198_PRESENT': [False] * 4,
    })
    metrics = [{'batch_id': idx, 'scenario': 'drift', **evaluate_histories(
        records[records.BATCH_ID <= idx], .5, idx)} for idx in (1, 2)]
    batches = [{'batch_id': idx, 'start': '2019-11-01', 'end': '2019-11-05'} for idx in (1, 2)]
    rule, state = evaluate_rule(records, batches, None, 3.46)
    assert rule is None and state.startswith('R_198_no_disponible')
    summary = business_table(batches, metrics, 'drift', 20, rule)
    assert summary[0]['alertas_lote'] == 2 and summary[0]['eventos_lote'] == 1
    assert summary[1]['alertas_lote'] == summary[1]['aciertos_lote'] == summary[1]['eventos_lote'] == 0
    assert summary[1]['modelo_lote'] == 0 and summary[1]['regla_lote'] is None


def test_age_uses_original_age_and_leaves_metrics_unknown_without_events():
    data = pd.DataFrame({'SSD_KEY': ['young'], 'OBSERVATION_DATE': [date(2019, 11, 19)],
                         'AGE_ORIGINAL': [200], 'DAYS_SINCE_FIRST_SEEN': [565],
                         'PROBABILIDAD': [.9], 'UMBRAL': [.8], 'TARGET_30D': [1],
                         'DAYS_TO_FAILURE': [15.]})
    rows = age_groups(data, ethics_policy()['edad'], 20)
    assert rows[0]['ssd'] == 1 and rows[0]['tasa_alerta'] == 1.
    assert rows[0]['estado'] == 'soporte_insuficiente' and rows[0]['costo'] is None
    assert rows[2]['ssd'] == 0


def test_approval_rejected_by_rule_and_timeout_are_durable(tmp_path):
    store = Store(tmp_path, 'sim')
    for identity, approve, status in [('blocked', True, 'rechazado_por_regla'),
                                      ('timeout', None, 'plazo_vencido')]:
        output = attempt_store(store, identity)
        output.write('comparison.json', {'eligible': identity == 'timeout'})
        result = record_review(store, identity, approve, 'SRE' if approve else '', 'motivo' if approve else '',
                               None, None)
        assert result['status'] == status and result == output.read('review.json')


def test_exported_business_rule_switches_api_with_real_signature(tmp_path, monkeypatch):
    class SyntheticCache:
        manifest = {'dataset_sha256': 'a' * 64}

        def read(self, start, end):
            return pd.DataFrame({'SSD_KEY': [f'ssd{i}' for i in range(100)],
                                 'OBSERVATION_DATE': [pd.Timestamp(start)] * 100,
                                 'R_198': np.arange(100).astype(np.float32),
                                 'TARGET_30D': np.tile([0, 1], 50)})

    budget = 8_000.
    csv = tmp_path / 'cost.csv'
    pd.DataFrame([{'corrida': 'regla_R_198', 'pliegue': i, 'k': 20, 'alertas_por_1000_cv': budget}
                  for i in range(4)]).to_csv(csv, index=False)
    signature = json.loads((FIXTURES / 'champion_signature.json').read_text())
    export = tmp_path / 'fallback'
    import mlflow

    uri = (tmp_path / 'tracking').as_uri()
    monkeypatch.setenv('MLFLOW_TRACKING_URI', uri)
    monkeypatch.setattr(mlflow.tracking._tracking_service.utils, '_tracking_uri', uri)
    monkeypatch.setattr(mlflow.tracking.fluent, '_active_experiment_id', None)
    mlflow.set_experiment('synthetic-business-rule')
    meta = export_rule(SyntheticCache(), signature, csv, 20, export)
    snapshot = load_fallback(export)
    assert snapshot.name == 'regla_R_198' and len(snapshot.columns) == 419
    assert mlflow.get_run(snapshot.run_id).data.tags['fase'] == 'baseline'
    sample = json.loads((FIXTURES / 'prediction_regression.json').read_text())['inputs'][0]
    with TestClient(create_app(Loader())) as normal:
        assert not normal.post('/predecir', json={'R_198': 1.0}).json()['fallback']
    monkeypatch.setenv('FALLBACK_EXPORTED_DIR', str(export))
    monkeypatch.setenv('FORCE_FALLBACK', 'true')
    with TestClient(create_app(Loader())) as api:
        data = api.post('/predecir', json={**sample, 'R_198': 10_000}).json()
        assert data['nombre_fallback'] == 'regla_R_198' and data['decision']
        assert data['umbral'] == meta['threshold']
        assert api.get('/salud').json()['fallback_activo'] == 'regla_R_198'
        assert api.get('/modelo').json()['fallback'] is True
    monkeypatch.setenv('FORCE_FALLBACK', 'false')
    with TestClient(create_app(Loader())) as normal:
        assert not normal.post('/predecir', json={'R_198': 1.0}).json()['fallback']
