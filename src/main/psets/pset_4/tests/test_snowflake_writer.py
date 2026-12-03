import pytest
from kestra_ingestion.snowflake import SnowflakeWriter
from api.audit.records import record


class Resource:
    def __init__(self):
        self.statements = []
        self.committed = False
        self.rolled_back = False
        self.fail_classification = False

    def __enter__(self): return self
    def __exit__(self, *args): pass
    def cursor(self): return self

    def execute(self, sql, params=None):
        self.statements.append((sql, params))
        if self.fail_classification and '.CLASIFICACIONES' in sql:
            raise ConnectionError('classification write failed')

    def commit(self): self.committed = True
    def rollback(self): self.rolled_back = True


@pytest.fixture
def connection(monkeypatch):
    import snowflake.connector
    resource = Resource()
    options = {}

    def connect(**kw):
        options.update(kw)
        return resource

    monkeypatch.setattr(snowflake.connector, 'connect', connect)
    for name in ['ACCOUNT', 'USER', 'PASSWORD', 'WAREHOUSE']:
        monkeypatch.setenv('SNOWFLAKE_' + name, 'test')
    monkeypatch.setenv('SNOWFLAKE_EDA_PAT', 'pat')
    monkeypatch.setenv('SNOWFLAKE_OPERATIONS_DATABASE', 'S_CDATOS_PSET4')
    monkeypatch.setenv('SNOWFLAKE_OPERATIONS_SCHEMA', 'S_CDATOS_OPERACIONES')
    return resource, options


def test_parameterized_merges_preserve_input_and_classification_keys(connection):
    resource, options = connection
    SnowflakeWriter().write({**record({'R_1': 1.}, {'id_prediccion': 'test'}, 1.), 'idempotency_key': 'hash'})
    assert resource.statements[0][0] == 'BEGIN'
    inputs, classifications = resource.statements[1:]
    assert 'S_CDATOS_PSET4.S_CDATOS_OPERACIONES.PREDICCIONES' in inputs[0]
    assert 't.IDEMPOTENCY_KEY = s.r:idempotency_key' in inputs[0]
    assert 'S_CDATOS_PSET4.S_CDATOS_OPERACIONES.CLASIFICACIONES' in classifications[0]
    assert 't.ID_PREDICCION = s.r:output:id_prediccion' in classifications[0]
    for sql, params in [inputs, classifications]:
        assert '%s' in sql and 'WHEN MATCHED' not in sql
        import json
        assert json.loads(params[0])[0]['idempotency_key']=='hash'
    assert 'inputs' in json.loads(inputs[1][0])[0]
    assert 'inputs' not in json.loads(classifications[1][0])[0]
    assert options['password'] == 'pat'
    assert resource.committed and not resource.rolled_back


def test_both_registry_writes_rollback_if_classification_fails(connection):
    resource, _ = connection
    resource.fail_classification = True
    with pytest.raises(ConnectionError):
        SnowflakeWriter().write({**record({'R_1': 1.}, {'id_prediccion': 'test'}, 1.), 'idempotency_key': 'hash'})
    assert resource.rolled_back
    assert not resource.committed

def test_bulk_merge_deduplicates_source_inputs_but_keeps_each_event(connection):
    import json
    resource,_=connection
    rows=[{**record({'R_1':1.},{'id_prediccion':name},1.),'idempotency_key':'same-input'} for name in ['first','second']]
    SnowflakeWriter().write_many(rows)
    inputs=json.loads(resource.statements[1][1][0])
    events=json.loads(resource.statements[2][1][0])
    assert len(inputs)==1
    assert inputs[0]['output']['id_prediccion']=='first'
    assert len(events)==2
    assert resource.committed
