"""Ciclo offline con datos sintéticos, las 419 features y MLflow SQLite real."""
from datetime import date, timedelta
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import mlflow
from mlflow.models import infer_signature
import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.services.loader import Loader
from monitoreo.assessment import assess
from monitoreo.linaje import monitored_lineage, bound_calibration
from registry.client import SDKClient
from registry.transitions import Transitions
from retraining.datos import holdout_inputs
from retraining.evaluacion import training_module
from retraining.negocio import journal_markers
from retraining.politica import load_policy
from retraining.reentrenar import attempt_store, plan_attempt, record_review
from simulacion.batches import build_batches
from simulacion.metrics import evaluate_histories
from simulacion.storage import Store


FIXTURES = Path(__file__).parent / 'fixtures'
COLUMNS = [entry['name'] for entry in json.loads((FIXTURES / 'champion_signature.json').read_text())]
SOURCE = 'SYNTHETIC.SSD.OBT'
NAME = 'ssd-synthetic'
PIPELINE = training_module('pipeline')


def observations(days, inverse=False):
    result = pd.DataFrame(0., index=range(80 * len(days)), columns=COLUMNS, dtype=np.float32)
    disks = np.tile(np.arange(80), len(days))
    failures = disks < 24
    result['DAYS_SINCE_FIRST_SEEN'] = np.float32(420)
    result['R_198'] = np.where(failures ^ inverse, 100., 0.).astype(np.float32)
    # El target está separado de las 419 features. Cada observación positiva anticipa el evento.
    result = result.assign(SSD_KEY=[f'SSD_{i:02}' for i in disks],
                           OBSERVATION_DATE=np.repeat(pd.to_datetime(days), 80),
                           TARGET_30D=failures.astype(int), DAYS_TO_FAILURE=np.where(failures, 15., np.nan))
    return result


def save_cache(root, parts):
    datos = training_module('datos')
    snap = root / 'obt_mc1'
    for month, frame in parts.items():
        directory = snap / f'mes={month}'
        directory.mkdir(parents=True)
        frame.to_parquet(directory / 'synthetic.parquet', index=False)
    datos.escribir_manifiesto(snap, tabla=SOURCE, sql='SELECT synthetic', extraido_en='2026-01-01')
    datos.construir_cache(snap, root / 'cache_R')


def make_store(root, identity, contract, live, batches):
    store = Store(root, identity)
    store.write('manifest.json', {'simulation_id': identity, 'batches': batches, 'clock': '2019-12-30',
                                  'config': {'contract': contract, 'source': SOURCE}})
    cfg = {'min_batch_rows': 1, 'min_reference_rows': 1, 'cv_std_multiplier': 2, 'min_events': 20,
           'psi_alert': .25, 'psi_warning': .10, 'receiver': 'datos', 'severity': 'alta', 'window': 'lote'}
    cv = {'mean': .1, 'std': .01, 'same_window': False}
    for batch in batches:
        bid = batch['batch_id']
        in_prefix = live[live.BATCH_ID <= bid]
        performance = evaluate_histories(in_prefix, contract['umbral'], bid)
        record = {'scenario': 'drift', 'batch_id': bid, **performance}
        rows = store.read('evaluations.json', [])
        store.write('evaluations.json', [*rows, record])
        if bid <= 5:
            report = assess({}, performance, cv, 80, 100, cfg)
            assert any(alert['metric'] == 'costo_vs_no_actuar' for alert in report['alerts'])
            store.write(f'monitoring_drift_{bid}.json', report)
    return store


def test_cycle_real_registry_retry_and_review(tmp_path, monkeypatch):
    root = tmp_path / 'simulations'
    config = tmp_path / 'policy'
    config.mkdir()
    csv = config / 'costo_por_pliegue.csv'
    budget = 8000.
    pd.DataFrame([{'corrida': 'synthetic_cv', 'pliegue': i, 'k': 20, 'eventos': 24,
                   'costo_sin_modelo': 1000., 'costo': 999. + i, 'alertas_por_1000_cv': budget}
                  for i in range(4)]).to_csv(csv, index=False)
    bindings = {'csv_sha256': hashlib.sha256(csv.read_bytes()).hexdigest(),
                'cv_runs': {'synthetic_cv': 'synthetic-cv-run'}}
    (config / 'reference.json').write_text(json.dumps(bindings))
    uri = f"sqlite:///{tmp_path / 'tracking.db'}"
    for key, value in {'MLFLOW_TRACKING_URI': uri, 'MLFLOW_REGISTRY_URI': uri, 'MLFLOW_EXPERIMENTO': 'synthetic-retraining',
                       'SIMULATIONS_DIR': str(root), 'REGISTRY_STATE_DIR': str(tmp_path / 'journal'),
                       'REGISTRY_CONFIG_DIR': str(config), 'RETRAINING_DEVICE': 'cpu',
                       'MODEL_URI': f'models:/{NAME}@champion', 'RETRAINING_EXECUTOR': 'local',
                       'TRAINING_GIT_COMMIT': 'revision-de-prueba-sintetica'}.items():
        monkeypatch.setenv(key, value)
    # MLflow con SQLite crea ./mlruns: usar tmp_path, porque /app es de solo lectura en la imagen de CI.
    monkeypatch.setenv('PYTHONPATH', os.pathsep.join(
        os.path.abspath(path) for path in os.environ.get('PYTHONPATH', '').split(os.pathsep) if path))
    monkeypatch.chdir(tmp_path)
    # Aislar el singleton de MLflow de otros tests.
    monkeypatch.setattr(mlflow.tracking._tracking_service.utils, '_tracking_uri', uri)
    monkeypatch.setattr(mlflow.tracking._model_registry.utils, '_registry_uri', uri)
    previous_experiment = mlflow.tracking.fluent._active_experiment_id
    monkeypatch.setattr(mlflow.tracking.fluent, '_active_experiment_id', previous_experiment)
    client = mlflow.MlflowClient(tracking_uri=uri, registry_uri=uri)
    client.create_experiment('synthetic-retraining', artifact_location=(tmp_path / 'artifacts').as_uri())
    mlflow.set_experiment('synthetic-retraining')
    transitions = Transitions(SDKClient(client), tmp_path / 'journal', bindings)
    pl = PIPELINE
    old = observations([date(2019, 9, 30)], inverse=True)
    hp = {'n_estimators': 8, 'max_depth': 2, 'learning_rate': .5, 'n_jobs': 1, 'device': 'cpu'}
    champion = pl.construir_modelo('xgboost', hp, 42)
    champion.fit(old[COLUMNS], old.TARGET_30D)
    # Mantiene un float opcional en la firma para verificar que el challenger lo hereda.
    sample = old[COLUMNS].head(5).copy()
    sample.loc[sample.index[0], 'R_1_MEAN_SHIFT_7D'] = np.nan
    signature = infer_signature(sample, pl._score(champion, sample))
    run_id = pl.registrar_corrida(nombre='champion_sintetico', fase='final', familia='xgboost', modelo=champion,
                                  seed=42, metricas={'tau_operacion': .85, 'presupuesto_alertas_por_1000': budget},
                                  datos={}, X_ejemplo=sample, firma=signature,
                                  params_extra={'origen': 'synthetic_cv', 'entrenamiento': '2018-01-03 a 2019-09-30',
                                                'frac_sanos_train': 1., **{f'hp_{key}': value for key, value in hp.items()}},
                                  tags_extra={'corrida_cv': 'synthetic-cv-run'})
    registered = mlflow.register_model(f'runs:/{run_id}/pipeline', NAME)
    client.set_registered_model_alias(NAME, 'champion', registered.version)
    contract = {'nombre': NAME, 'version': str(registered.version), 'run_id': run_id, 'umbral': .85, 'columns': COLUMNS}
    days = [date(2019, 11, d) for d in range(1, 31) if d not in (9, 10, 11, 12)]
    nov = observations(days)
    oct_data = observations([date(2019, 10, 1) + timedelta(days=i) for i in range(19)])
    raw = tmp_path / 'training'
    save_cache(raw, {'2018-01': observations([date(2018, 1, 3)], inverse=True), '2019-09': old, '2019-10': oct_data, '2019-11': nov})
    monkeypatch.setenv('DATOS_DIR', str(raw))
    contract['dataset_sha256'] = training_module('datos').leer_manifiesto(raw / 'obt_mc1')['dataset_sha256']
    batches = [{**batch.to_dict(), 'scored': True} for batch in build_batches(observation_dates=days)]
    live = nov.copy()
    for batch in batches:
        in_batch = live.OBSERVATION_DATE.between(batch['start'], batch['end'])
        live.loc[in_batch, 'BATCH_ID'] = batch['batch_id']
        batch['expected_rows'] = int(in_batch.sum())
    live['PROBABILIDAD'] = pl._score(champion, live[COLUMNS])
    assert len(COLUMNS) == 419
    assert (holdout_inputs(nov, COLUMNS, 'drift', 5).DAYS_SINCE_FIRST_SEEN == 785).all()
    assert (nov.DAYS_SINCE_FIRST_SEEN == 420).all()
    policies = load_policy()

    with TestClient(create_app(Loader())) as api:
        assert api.get('/modelo').json()['version'] == '1'
        for identity, approval in [('rechazo', False), ('aceptado', True)]:
            store = make_store(root, identity, contract, live, batches)
            monkeypatch.setenv('SIMULATION_ID', identity)
            monkeypatch.setenv('RETRAINING_ATTEMPT', identity)
            plan = plan_attempt(store, identity, 'drift', '2019-12-21', policy=policies)
            assert plan['motivo'] == 'desempeno' and plan['batches'] == [4, 5]
            assert plan['batch']['batch_id'] == 5 and plan['training_end'] == '2019-10-19'
            command = [sys.executable, '-m', 'retraining.reentrenar', 'execute']
            completed = subprocess.run(command, capture_output=True, text=True, env=os.environ)
            assert completed.returncode == 0, completed.stderr
            output = attempt_store(store, identity)
            comparison = output.read('comparison.json')
            assert comparison['eligible'] and comparison['challenger']['training_end'] == '2019-10-19'
            assert comparison['champion']['operating_threshold'] != .85
            assert comparison['champion']['labels_sha256'] == comparison['challenger']['labels_sha256']
            assert comparison['champion_serving']['threshold'] == .85
            assert comparison['challenger']['rows'] == 240
            rv = comparison['challenger']['version']
            assert str(client.get_model_version_by_alias(NAME, 'challenger').version) == rv
            run = client.get_run(comparison['challenger']['run_id'])
            assert run.data.tags['fase'] == 'reentrenamiento' and run.data.tags['motivo'] == 'desempeno'
            assert run.data.params['hp_n_estimators'] == '8'
            assert mlflow.models.get_model_info(f'models:/{NAME}/{rv}').signature == signature
            completed = subprocess.run(command, capture_output=True, text=True, env=os.environ)
            assert completed.returncode == 0, completed.stderr
            assert len(client.search_model_versions(f"name = '{NAME}'")) == int(rv)
            assert len(client.search_runs([run.info.experiment_id], f"tags.simulation_id = '{identity}'")) == 1
            assert str(client.get_model_version_by_alias(NAME, 'champion').version) == '1'
            result = record_review(store, identity, approval, 'SRE', 'Revisión offline', transitions, csv)
            assert result['status'] == ('promovido' if approval else 'rechazado')
            assert result == record_review(store, identity, approval, 'SRE', 'Revisión offline', transitions, csv)
            marker = journal_markers(store, 'drift')[0]
            assert marker['training_state'] == 'training.completed' and marker['cambio_en_servicio'] is approval
            assert str(client.get_model_version_by_alias(NAME, 'champion').version) == (rv if approval else '1')
            assert not plan_attempt(store, 'nuevo', 'drift', '2019-12-21')['train']
        api.app.state.registry.refresh()
        assert api.get('/modelo').json()['version'] == rv
        assert api.post('/predecir', json={k: float(v) for k, v in nov.iloc[0][COLUMNS].items()}).status_code == 200

    cv = {'run_id': run_id, 'mean': .1, 'std': .01, 'same_window': False}
    lineage = monitored_lineage(SDKClient(client), {**contract, 'version': rv, 'run_id': run.info.run_id}, cv, bindings)
    assert lineage['window'] == ['2018-01-03', '2019-10-19']
    assert bound_calibration({'run_id': run_id}, lineage) == (None, 'uncalibrated_after_retraining')
    with pytest.raises(ValueError, match='lineage'):
        monitored_lineage(SDKClient(client), {**contract, 'version': rv, 'run_id': run.info.run_id}, cv,
                          {'cv_runs': {}})
