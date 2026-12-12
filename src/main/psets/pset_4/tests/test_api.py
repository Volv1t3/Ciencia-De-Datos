import numpy as np
from fastapi.testclient import TestClient
from api.main import create_app
from api.models.signature import build_schema
from api.models.snapshot import Snapshot

class Pipeline:
    def predict_proba(self, frame):
        assert list(frame.columns) == ['R_198']
        return np.array([[0.2, 0.8]])

class Loader:
    version = '5'
    fail = False
    def load(self, current):
        if self.fail:
            raise RuntimeError('offline')
        schema = build_schema([{'name': 'R_198', 'type': 'double'}])
        return Snapshot('ssd-failure-modelo', 'champion', self.version, 'run', 0.7, Pipeline(), schema, ('R_198',))

def test_contract_and_alias_reload():
    loader = Loader()
    app = create_app(loader)
    with TestClient(app) as client:
        assert client.get('/salud').json()['modelo_cargado']
        result = client.post('/predecir', json={'R_198': 1.0})
        assert result.status_code == 200
        assert result.json()['decision'] is True
        assert result.json()['version_modelo'] == '5'
        for payload in [{}, {'R_198': '1'}, {'R_198': 1, 'TARGET_30D': 1}]:
            assert client.post('/predecir', json=payload).status_code == 422
        loader.version = '6'
        app.state.registry.refresh()
        assert client.get('/modelo').json()['version'] == '6'
        loader.fail = True
        app.state.registry.refresh()
        assert client.get('/modelo').json()['version'] == '6'
        assert client.get('/salud').json()['recarga_fallida']

def test_initial_failure_is_not_fake_prediction():
    loader = Loader()
    loader.fail = True
    with TestClient(create_app(loader)) as client:
        assert client.get('/modelo').status_code == 503
        assert client.post('/predecir', json={'R_198': 1}).status_code == 503

def test_real_training_signature_missing_values():
    import json
    from pathlib import Path
    from pydantic import ValidationError
    import pytest
    signature = json.loads((Path(__file__).parent / 'fixtures/champion_signature.json').read_text())
    schema = build_schema(signature)
    assert len(schema.model_fields) == 419
    payload = {c['name']: (1.0 if c.get('required', True) else None) for c in signature}
    assert schema.model_validate(payload)
    for invalid in [{**payload, 'R_1': 'invalid'}, {**payload, 'R_1': float('inf')},
                    {**payload, 'TARGET_30D': 1}]:
        with pytest.raises(ValidationError):
            schema.model_validate(invalid)

def test_mc1_domain_bounds_and_signed_shifts():
    import pytest
    from pydantic import ValidationError
    names = ['DAYS_SINCE_FIRST_SEEN', 'R_1_COUNT_7D', 'R_1_PREV_COUNT_30D',
             'R_1_MEAN_VALID_7D', 'R_1_MEAN_SHIFT_VALID_30D', 'R_1_MEAN_SHIFT_7D']
    schema = build_schema([{'name': n, 'type': 'float'} for n in names])
    valid = dict(zip(names, [0., 7., 30., 0., 1., -100.]))
    assert schema.model_validate(valid)
    for field, value in [('DAYS_SINCE_FIRST_SEEN', -1.), ('DAYS_SINCE_FIRST_SEEN', 0.5),
                         ('R_1_COUNT_7D', 8.), ('R_1_COUNT_7D', 1.5),
                         ('R_1_PREV_COUNT_30D', -1.), ('R_1_MEAN_VALID_7D', 2.),
                         ('R_1_MEAN_SHIFT_VALID_30D', 0.5)]:
        with pytest.raises(ValidationError) as error:
            schema.model_validate({**valid, field: value})
        assert error.value.errors()[0]['loc'] == (field,)

def test_invalid_numeric_flag_returns_field_specific_422():
    loader=Loader()
    base=loader.load
    def load(current):
        s=base(current)
        return Snapshot(s.name,s.alias,s.version,s.run_id,s.threshold,s.pipeline,
                        build_schema([{'name':'R_1_MEAN_VALID_7D','type':'float'}]),('R_1_MEAN_VALID_7D',))
    loader.load=load
    with TestClient(create_app(loader)) as client:
        result=client.post('/predecir',json={'R_1_MEAN_VALID_7D':2.})
        assert result.status_code==422
        assert result.json()['detail'][0]['loc']==['body','R_1_MEAN_VALID_7D']

def test_simulation_context_is_audited_but_never_a_model_feature(tmp_path):
    import json
    from api.audit.transaction_log import TransactionLog
    context={'simulation_id':'trial','batch_id':1,'scenario':'clean','ssd_key':'a'*64,
             'observation_date':'2019-11-01','simulated_at':'2019-11-04'}
    log=TransactionLog(tmp_path)
    with TestClient(create_app(Loader(),outbox=log)) as client:
        contract=client.get('/modelo/contrato').json()
        assert contract['columns']==['R_198']
        response=client.post('/predecir',json={'R_198':1.},headers={
            'X-Simulation-Context':json.dumps(context),'X-Model-Version':'5','X-Model-Run-ID':'run'})
        assert response.status_code==200
        stored=json.loads(next((tmp_path/'pending').glob('*.jsonl')).read_text())
        assert stored['simulation']==context
        assert stored['inputs']=={'R_198':1.}
        changed=client.post('/predecir',json={'R_198':1.},headers={'X-Model-Version':'6'})
        assert changed.status_code==409
        context['TARGET_30D']=1
        assert client.post('/predecir',json={'R_198':1.},headers={'X-Simulation-Context':json.dumps(context)}).status_code==422

def test_metrics_separate_validation_from_server_errors():
    """Semana 13: /metrics distingue la entrada inválida (422) del fallo del servicio (5xx)."""
    from prometheus_client import REGISTRY

    def count(status):
        labels = {'method': 'POST', 'route': '/predecir', 'status': status}
        return REGISTRY.get_sample_value('pset4_http_requests_total', labels) or 0.0

    class Broken(Pipeline):
        def predict_proba(self, frame):
            raise RuntimeError('modelo roto')

    class BreakingLoader(Loader):
        broken = False
        def load(self, current):
            snapshot = super().load(current)
            if not self.broken:
                return snapshot
            schema = build_schema([{'name': 'R_198', 'type': 'double'}])
            return Snapshot('ssd-failure-modelo', 'champion', '7', 'run', 0.7, Broken(), schema, ('R_198',))

    loader = BreakingLoader()
    app = create_app(loader)
    before = {status: count(status) for status in ('200', '422', '503')}
    with TestClient(app) as client:
        assert client.post('/predecir', json={'R_198': 1.0}).status_code == 200
        assert client.post('/predecir', json={}).status_code == 422
        loader.broken = True
        app.state.registry.refresh()
        assert client.post('/predecir', json={'R_198': 1.0}).status_code == 503
        exposed = client.get('/metrics').text
    assert {status: count(status) - before[status] for status in before} == {'200': 1, '422': 1, '503': 1}
    assert 'pset4_http_request_duration_seconds_bucket' in exposed
