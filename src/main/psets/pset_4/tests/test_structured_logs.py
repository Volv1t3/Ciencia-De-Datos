import json
from fastapi.testclient import TestClient
from api.main import create_app
from test_api import Loader
from operational.logging import configure_logging, bind_context, current_context
from kestra_ingestion.consumer import Consumer
from api.audit.transaction_log import TransactionLog
from test_audit import event, Writer

def test_api_logs_contain_mdc_and_no_payload(tmp_path, monkeypatch):
    monkeypatch.setenv('API_LOG_DIR',str(tmp_path))
    with TestClient(create_app(Loader())) as client:
        response=client.post('/predecir',json={'R_198':1.},headers={'X-Request-ID':'correlated'})
        assert response.status_code==200
        client.get('/salud',headers={'X-Request-ID':'next-request'})
    logs=[json.loads(line) for line in (tmp_path/'api.jsonl').read_text().splitlines()]
    audit=next(row for row in logs if row['event']=='transaction_published')
    assert audit['mdc']['request_id']=='correlated'
    assert audit['mdc']['prediction_id']==response.json()['id_prediccion']
    assert audit['mdc']['model_version']=='5'
    assert 'inputs' not in audit
    requests=[row for row in logs if row['event']=='request_completed']
    assert requests[-1]['mdc']['request_id']=='next-request'
    assert 'prediction_id' not in requests[-1]['mdc']

def test_kestra_logs_join_execution_and_prediction_mdc(tmp_path):
    configure_logging('kestra',tmp_path/'logs')
    log=TransactionLog(tmp_path/'transactions')
    with bind_context(request_id='origin-request',trace_id='trace'):
        value=event({'a':1.})
    log.append(value)
    writer=Writer()
    writer.fail=False
    with bind_context(execution_id='exec',flow_id='predicciones_replay',task_id='ingest_transactions'):
        Consumer(tmp_path/'transactions',writer).drain()
    data=json.loads((tmp_path/'logs/kestra.jsonl').read_text().splitlines()[0])
    assert data['mdc']['execution_id']=='exec'
    assert data['mdc']['request_id']=='origin-request'
    assert data['mdc']['prediction_id']==value['output']['id_prediccion']
    assert not current_context()
