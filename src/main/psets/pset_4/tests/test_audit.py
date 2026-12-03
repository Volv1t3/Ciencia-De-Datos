import json
from uuid import uuid4
import pytest
from api.audit.records import record
from api.audit.transaction_log import TransactionLog
from kestra_ingestion.consumer import Consumer
from kestra_ingestion.records import prepare_record

class Writer:
    def __init__(self):
        self.rows = {}
        self.fail = True
    def write(self, value):
        if self.fail:
            raise ConnectionError('offline')
        self.rows.setdefault(value['idempotency_key'], value)

def event(inputs):
    return record(inputs, {'id_prediccion': str(uuid4()), 'probabilidad': 0.8,
                          'umbral':0.7, 'decision':True, 'fallback':False,
                          'accion':'alerta_preventiva_revision_y_migracion',
                          'version_modelo':'5', 'run_id':'run'}, 1.2)

def test_hash_is_computed_only_by_consumer_and_ignores_event_identity():
    a, b = event({'a': 1., 'b': None}), event({'b': None, 'a': 1.})
    assert 'idempotency_key' not in a
    assert prepare_record(a)['idempotency_key'] == prepare_record(b)['idempotency_key']
    assert a['output']['id_prediccion'] != b['output']['id_prediccion']
    assert a['timestamp'].endswith('+00:00')
    assert prepare_record(a)['idempotency_key'] != prepare_record(event({'a': 2., 'b': None}))['idempotency_key']

def test_durable_ingestion_after_outage_and_restart(tmp_path):
    writer = Writer()
    log = TransactionLog(tmp_path)
    log.append(event({'a': 1.}))
    log.append(event({'a': 1.}))
    with pytest.raises(ConnectionError):
        Consumer(tmp_path, writer).drain()
    assert len(list((tmp_path/'pending').glob('*.jsonl'))) == 2
    writer.fail = False
    Consumer(tmp_path, writer).drain()
    assert len(writer.rows) == 1
    assert not list((tmp_path/'pending').glob('*.jsonl'))
    assert len(list((tmp_path/'processed').rglob('*.jsonl'))) == 2
    archived=json.loads(next((tmp_path/'processed').rglob('*.jsonl')).read_text())
    assert len(archived['idempotency_key'])==64
    assert 'timestamp' in archived['ingestion']

def test_commit_then_network_failure_replays_without_duplicate(tmp_path):
    writer = Writer()
    writer.fail = False
    original = writer.write
    def ambiguous(value):
        original(value)
        raise ConnectionError('lost acknowledgement')
    writer.write = ambiguous
    TransactionLog(tmp_path).append(event({'a': 1.}))
    consumer = Consumer(tmp_path, writer)
    with pytest.raises(ConnectionError):
        consumer.drain()
    writer.write = original
    consumer.drain()
    assert len(writer.rows) == 1

def test_api_publishes_transaction_without_warehouse_imports(tmp_path, monkeypatch):
    import builtins
    from fastapi.testclient import TestClient
    from api.main import create_app
    from test_api import Loader
    original_import = builtins.__import__
    def restricted(name, *args, **kwargs):
        if name.startswith(('snowflake', 'kestra_ingestion')):
            raise AssertionError('API must not import the ingestion runtime')
        return original_import(name, *args, **kwargs)
    monkeypatch.setattr(builtins, '__import__', restricted)
    log = TransactionLog(tmp_path)
    with TestClient(create_app(Loader(), outbox=log)) as client:
        response = client.post('/predecir', json={'R_198': 1.}, headers={'X-Request-ID':'audit-test'})
        assert response.status_code == 200
        data = json.loads(next((tmp_path/'pending').glob('*.jsonl')).read_text())
        assert data['output']['id_prediccion'] == response.json()['id_prediccion']
        assert data['output']['run_id'] == 'run'
        assert data['inputs'] == {'R_198': 1.}
        assert data['latency_ms'] >= 0
        assert 'idempotency_key' not in data
        assert data['mdc']['request_id']=='audit-test'
        assert data['mdc']['prediction_id']==response.json()['id_prediccion']

def test_api_refuses_success_if_disk_cannot_record(tmp_path):
    from fastapi.testclient import TestClient
    from api.main import create_app
    from test_api import Loader
    log = TransactionLog(tmp_path)
    def fail(record):
        raise OSError('disk full')
    log.append = fail
    with TestClient(create_app(Loader(), outbox=log)) as client:
        assert client.post('/predecir',json={'R_198':1.}).status_code == 503

def test_invalid_transaction_remains_pending(tmp_path):
    log = TransactionLog(tmp_path)
    value = event({'a': 1.})
    value['output']['probabilidad'] = 5.
    log.append(value)
    writer = Writer()
    writer.fail = False
    with pytest.raises(ValueError):
        Consumer(tmp_path, writer).drain()
    assert len(list((tmp_path/'pending').glob('*.jsonl'))) == 1
    assert not writer.rows


def test_bulk_ingestion_is_bounded_and_archives_only_committed_chunks(tmp_path,monkeypatch):
    class BulkWriter:
        sizes=[]
        def write_many(self,values):
            self.sizes.append(len(values))
            if len(self.sizes)==2:raise ConnectionError('second transaction failed')
    log=TransactionLog(tmp_path)
    for i in range(1025):log.append(event({'a':float(i)}))
    writer=BulkWriter()
    with pytest.raises(ConnectionError):Consumer(tmp_path,writer).drain()
    assert writer.sizes==[1024,1]
    assert len(list((tmp_path/'processed').rglob('*.jsonl')))==1024
    assert len(list((tmp_path/'pending').glob('*.jsonl')))==1


def test_archive_publication_failure_preserves_all_pending_inputs(tmp_path,monkeypatch):
    class BulkWriter:
        def write_many(self,values):pass
    log=TransactionLog(tmp_path)
    log.append(event({'a':1.}));log.append(event({'a':2.}))
    consumer=Consumer(tmp_path,BulkWriter());publish=consumer._publish_archive;calls=[]
    def failing(path,value):
        calls.append(path)
        if len(calls)==2:raise OSError('archive volume unavailable')
        return publish(path,value)
    monkeypatch.setattr(consumer,'_publish_archive',failing)
    with pytest.raises(OSError):consumer.drain()
    assert len(list((tmp_path/'pending').glob('*.jsonl')))==2
    monkeypatch.setattr(consumer,'_publish_archive',publish)
    assert consumer.drain()==2
    assert len(list((tmp_path/'processed').rglob('*.jsonl')))==2
    assert not list((tmp_path/'pending').glob('*.jsonl'))
