from datetime import date,timedelta
import json
from pathlib import Path
from uuid import uuid4
import pandas as pd
import pytest
from simulacion.batches import build_batches,is_mature
from simulacion.drift import alter_inputs
from simulacion.queries import feature_query
from simulacion.storage import Store
from simulacion.runner import initialize,predict_batch,evaluate_due


def test_eight_batches_cover_only_holdout_without_gaps_or_overlap():
    batches=build_batches()
    assert len(batches)==8
    assert batches[0].start==date(2019,11,1)
    assert batches[-1].end==date(2019,11,30)
    for previous,current in zip(batches,batches[1:]):
        assert current.start==previous.end+timedelta(days=1)
    for batch in batches:
        assert batch.available_on==batch.end+timedelta(days=30)
        assert not is_mature(batch,batch.available_on-timedelta(days=1))
        assert is_mature(batch,batch.available_on)
    with pytest.raises(ValueError):build_batches(7)


def test_feature_sql_preserves_full_age_history_without_selecting_truth():
    sql=feature_query('D.S.OBT',['DAYS_SINCE_FIRST_SEEN','R_198'],2)
    assert 'TARGET_30D' not in sql and 'DAYS_TO_FAILURE' not in sql
    assert 'UNBOUNDED PRECEDING AND CURRENT ROW' in sql
    assert 'WHERE OBSERVATION_DATE' in sql[sql.index('FROM aged'):]
    assert 'SHA2(SSD_KEY,256)' in sql
    with pytest.raises(ValueError):feature_query('D.S.OBT; DROP DATABASE X',['R_198'])


def test_drift_is_exactly_one_feature_one_batch_and_does_not_mutate_control():
    original={'DAYS_SINCE_FIRST_SEEN':100.,'R_198':None,'R_1_MEAN_SHIFT_7D':-3.}
    assert alter_inputs(original,'clean',5)==original
    assert alter_inputs(original,'drift',4)==original
    changed=alter_inputs(original,'drift',5)
    assert changed=={**original,'DAYS_SINCE_FIRST_SEEN':465.}
    assert original['DAYS_SINCE_FIRST_SEEN']==100.


class FakeRepository:
    source='D.S.OBT'
    def __init__(self):
        # Synthetic complete cadence isolates the clock/retry contract; real metric fixtures
        # are tested independently in test_modelo.py and need not have 30 rows per SSD.
        days=pd.date_range('2019-11-01','2019-11-30')
        self.data=pd.DataFrame({'SSD_KEY':['a'*64]*30,'OBSERVATION_DATE':days,
          'DAYS_SINCE_FIRST_SEEN':list(range(30)),
          'DAYS_TO_FAILURE':[(pd.Timestamp('2019-12-01')-d).days for d in days],
          'TARGET_30D':[1.]*30})
        self.label_reads=[]
        self.saved=[]

    def freeze_features(self,*args):
        return {pd.Timestamp(k).date().isoformat():int(v) for k,v in self.data.groupby('OBSERVATION_DATE').size().items()}
    def save_lots(self,manifest):pass
    def mark_scored(self,*args):pass
    def scored_ids(self,*args):return {}
    def feature_rows(self,simulation_id,batch):
        frame=self.data[(self.data.OBSERVATION_DATE>=pd.Timestamp(batch['start']))&(self.data.OBSERVATION_DATE<=pd.Timestamp(batch['end']))]
        for _,row in frame.iterrows():
            yield row.SSD_KEY,row.OBSERVATION_DATE.date().isoformat(),{'DAYS_SINCE_FIRST_SEEN':float(row.DAYS_SINCE_FIRST_SEEN),'R_198':1.}
    def labeled_prefix(self,manifest,batch,scenario,as_of):
        assert as_of>=date.fromisoformat(batch['available_on'])
        self.label_reads.append((batch['batch_id'],scenario,as_of))
        frame=self.data[self.data.OBSERVATION_DATE<=pd.Timestamp(batch['end'])].copy()
        frame['BATCH_ID']=[next(b.batch_id for b in build_batches() if b.start<=day.date()<=b.end) for day in frame.OBSERVATION_DATE]
        frame['PROBABILIDAD']=0.8
        frame['VERSION_MODELO']='5';frame['RUN_ID']='run';frame['UMBRAL']=0.7
        return frame
    def save_evaluation(self,manifest,batch,scenario,as_of,metrics):self.saved.append((batch,scenario,metrics))


class FakeClient:
    def __init__(self,transactions):
        self.calls=[];self.transactions=transactions
    def contract(self):
        return {'columns':['DAYS_SINCE_FIRST_SEEN','R_198'],'version':'5','run_id':'run','umbral':0.7,'fallback':False}
    def predict(self,inputs,context,contract,request_id):
        from api.audit.records import record
        self.calls.append((inputs,context))
        assert 'TARGET_30D' not in inputs and 'DAYS_TO_FAILURE' not in inputs
        output={'id_prediccion':str(uuid4()),'probabilidad':0.8,'umbral':0.7,'decision':True,
                'fallback':False,'accion':'alerta_preventiva_revision_y_migracion','version_modelo':'5','run_id':'run'}
        self.transactions.append(record(inputs,output,1.,simulation=context))
        return output


def test_truth_is_hidden_until_horizon_and_evaluation_preserves_prefix(tmp_path):
    from api.audit.transaction_log import TransactionLog
    repo=FakeRepository();store=Store(tmp_path/'simulations','test');client=FakeClient(TransactionLog(tmp_path/'transactions'))
    initialize(repo,client,store,'test',1)
    for batch in build_batches():
        predict_batch(repo,client,store,batch.batch_id,tmp_path/'transactions')
        assert evaluate_due(repo,store,batch.end)==[]
        assert not repo.label_reads
    assert len(client.calls)==60  # 30 observations, clean + drift.
    assert evaluate_due(repo,store,date(2019,12,3))==[]
    first=evaluate_due(repo,store,date(2019,12,4))
    assert len(first)==2
    assert all(r['batch_id']==1 for r in first)
    final=evaluate_due(repo,store,date(2019,12,30))
    assert len(final)==16
    assert all(r['scope']=='cumulative_mature_prefix' for r in final)
    reads=len(repo.label_reads)
    assert evaluate_due(repo,store,date(2019,12,30))==final
    assert len(repo.label_reads)==reads


def test_partial_retry_reuses_durable_api_transaction(tmp_path):
    from api.audit.transaction_log import TransactionLog
    repo=FakeRepository();store=Store(tmp_path/'simulations','retry');client=FakeClient(TransactionLog(tmp_path/'transactions'))
    initialize(repo,client,store,'retry',1)
    original=client.predict
    def fail_after_first(*args):
        if client.calls:raise ConnectionError('HTTP interrupted')
        return original(*args)
    client.predict=fail_after_first
    with pytest.raises(ConnectionError):predict_batch(repo,client,store,1,tmp_path/'transactions')
    client.predict=original
    predict_batch(repo,client,store,1,tmp_path/'transactions')
    assert len(client.calls)==8  # First 4-day batch, 2 scenarios, no duplicate successful call.


def test_repository_refuses_truth_read_before_maturity_without_connecting():
    from simulacion.repository import Repository
    batch=build_batches()[0].to_dict()
    with pytest.raises(ValueError):Repository('D.S.OBT').labeled_prefix({},batch,'clean',date(2019,12,3))


def test_missing_observation_dates_keep_eight_nonempty_periods():
    observed=[date(2019,11,d) for d in range(1,31) if d not in (9,10,11,12)]
    batches=build_batches(observation_dates=observed)
    assert len(batches)==8
    assert batches[0].start==date(2019,11,1) and batches[-1].end==date(2019,11,30)
    assert all(any(b.start<=d<=b.end for d in observed) for b in batches)
    assert all(b.start==a.end+timedelta(days=1) for a,b in zip(batches,batches[1:]))
    with pytest.raises(ValueError):build_batches(observation_dates=observed[:7])


def test_parallel_predictions_preserve_chronology_and_durable_records(tmp_path,monkeypatch):
    from api.audit.transaction_log import TransactionLog
    monkeypatch.setenv('SIMULATION_PREDICTION_WORKERS','4')
    repo=FakeRepository();store=Store(tmp_path/'sim','parallel')
    client=FakeClient(TransactionLog(tmp_path/'transactions'))
    initialize(repo,client,store,'parallel',1)
    assert predict_batch(repo,client,store,1,tmp_path/'transactions')==8
    assert len(client.calls)==8
    assert len(list((tmp_path/'transactions/pending').glob('*.jsonl')))==8
    assert predict_batch(repo,client,store,1,tmp_path/'transactions')==0
    assert len(client.calls)==8
