import json
import logging
from contextlib import contextmanager
from pathlib import Path
import sys
import pytest
import yaml
from operational.logging import bind_context,current_context
from simulacion.storage import Store
import monitoreo.cli as cli

@pytest.fixture
def monitor_case(tmp_path,monkeypatch):
    store=Store(tmp_path/'simulations','test')
    store.write('manifest.json',{'simulation_id':'test','clock':'2019-11-04','config':{'contract':{'version':'5','run_id':'r5'}},
      'batches':[{'batch_id':1,'start':'2019-11-01','end':'2019-11-04','available_on':'2019-12-04'}]})
    store.write('monitoring_reference.json',{'version':'5','run_id':'r5','rows':1000,'query_sha256':'hash',
      'features':{'DAYS_SINCE_FIRST_SEEN':{'kind':'numeric','values':list(range(1000)),'cuts':[100,200,300,400,500,600,700,800,900]}},
      'cv':{'mean':.02,'std':.019,'same_window':False}})
    cfg={'min_batch_rows':1,'min_reference_rows':5,'psi_alert':.25,'cv_std_multiplier':2,'min_events':1,'window':'un_lote','severity':'alta','receiver':'team'}
    (tmp_path/'alertas.yml').write_text(yaml.safe_dump(cfg));monkeypatch.setattr(cli,'CONFIG',tmp_path)
    class Cursor:
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def execute(self,*args):pass
        def fetchall(self):return [(json.dumps({'DAYS_SINCE_FIRST_SEEN':2000.}),.8,True,1.)]
        def fetchone(self):return None
    class Connection(Cursor):
        def cursor(self):return Cursor()
    monkeypatch.setattr(cli,'connect',Connection)
    calls=[]
    monkeypatch.setattr(logging.getLogger('pset4.kestra.monitoring'),'warning',lambda event,**kw:calls.append((event,kw,current_context())))
    return store,calls


def test_refresh_does_not_repeat_sent_alert_and_has_complete_mdc(monitor_case):
    store,calls=monitor_case
    with bind_context(execution_id='execution',flow_id='produccion_lotes',task_id='advance_beyond_horizon'):
        cli.monitor(store,1);cli.monitor(store,1)
    sent=[c for c in calls if c[0]=='monitoring_alert']
    assert len(sent)==2  # One clean and one drift notification, not another pair on refresh.
    for _,kw,mdc in sent:
        assert mdc['flow_id']=='produccion_lotes' and mdc['task_id']=='advance_beyond_horizon'
        assert mdc['batch_id']==1 and mdc['scenario'] in ('clean','drift')
        assert mdc['model_version']=='5' and mdc['run_id']=='r5'
        assert len(kw['extra']['alert']['alert_id'])==64


@pytest.mark.parametrize("command",["batch","all"])
def test_main_uses_kestra_flow_and_task_environment(monitor_case,monkeypatch,command):
    store,_=monitor_case;contexts=[]
    monkeypatch.setenv('SIMULATION_ID','test');monkeypatch.setenv('SIMULATION_BATCH_ID','1')
    monkeypatch.setenv('KESTRA_EXECUTION_ID','e');monkeypatch.setenv('KESTRA_FLOW_ID','produccion_lotes');monkeypatch.setenv('KESTRA_TASK_ID','advance_beyond_horizon')
    monkeypatch.setattr(cli,'ROOT',store.directory.parent)
    monkeypatch.setattr(cli,'configure_logging',lambda *args:None)
    monkeypatch.setattr(cli,'monitor',lambda *args:contexts.append(current_context()))
    monkeypatch.setattr(sys,'argv',['monitor',command]);cli.main()
    assert contexts[0]['flow_id']=='produccion_lotes' and contexts[0]['task_id']=='advance_beyond_horizon'


def test_dashboard_cv_selectors_match():
    path=Path(__file__).parents[1]/'src/main/grafana/dashboards/batch-monitoring.json'
    if not path.exists():path=Path('/app/dashboard.json')
    panel=next(p for p in json.loads(path.read_text())['panels'] if p['id']==16)
    for target in panel['targets']:
        assert 'scenario=~"$scenario"' in target['expr'] and 'batch=~"$batch"' in target['expr']

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timezone,timedelta
from monitoreo.alert_lifecycle import AlertLedger,alert_id
from monitoreo.notifications import notify_once

SCOPE={'simulation_id':'test','scenario':'clean','batch_id':1,'model_version':'5','run_id':'r5'}
ALERT={'metric':'psi','feature':'age','value':.4,'threshold':.25,'severity':'alta'}


def test_lifecycle_survives_restart_updates_resolution_and_reopening(monitor_case):
    store,calls=monitor_case
    now=[datetime(2026,12,2,tzinfo=timezone.utc)]
    ledger=AlertLedger(store,clock=lambda:now[0])
    initial=ledger.observe(SCOPE,[ALERT],'2019-11-04',{})[0]
    assert len(notify_once(ledger,SCOPE,'2019-11-04'))==1
    now[0]+=timedelta(hours=1)
    ledger=AlertLedger(store,clock=lambda:now[0])
    changed=ledger.observe(SCOPE,[{**ALERT,'value':.8,'severity':'critical'}],'2019-12-04',{})[0]
    assert changed['alert_id']==initial['alert_id']
    assert changed['first_seen_at']==initial['first_seen_at']
    assert changed['last_seen_at']!=initial['last_seen_at']
    assert notify_once(ledger,SCOPE,'2019-12-04')==[]
    assert ledger.observe(SCOPE,[],'2019-12-04',{})[0]['status']=='resolved'
    assert ledger.observe(SCOPE,[ALERT],'2019-12-04',{})[0]['status']=='active'
    assert notify_once(ledger,SCOPE,'2019-12-04')==[]
    assert [e['kind'] for e in ledger.events()]==['detected','notification_claimed','updated','resolved','reopened']
    assert len(calls)==1


def test_concurrent_workers_only_one_claim(monitor_case):
    store,_=monitor_case;ledger=AlertLedger(store)
    identity=ledger.observe(SCOPE,[ALERT],'2019-11-04',{})[0]['alert_id']
    with ThreadPoolExecutor(max_workers=8) as pool:
        results=list(pool.map(lambda _:AlertLedger(store).claim(identity,'2019-11-04',{}),range(16)))
    assert sum(r is not None for r in results)==1
    assert sum(e['kind']=='notification_claimed' for e in ledger.events())==1


def test_existing_reports_are_imported_without_replaying_notifications(monitor_case):
    store,calls=monitor_case
    store.write('monitoring_clean_1.json',{'alerts':[ALERT]})
    ledger=AlertLedger(store)
    state=ledger.states(SCOPE)[0]
    assert state['first_seen_at'] is None  # Do not invent a historical detection time.
    assert state['legacy_notification_assumed'] is True
    ledger.observe(SCOPE,[ALERT],'2019-12-04',{})
    assert notify_once(ledger,SCOPE,'2019-12-04')==[] and calls==[]
    assert len(AlertLedger(store).events())==1


def test_failed_log_delivery_does_not_repeat_claim(monitor_case,monkeypatch):
    store,_=monitor_case;ledger=AlertLedger(store)
    ledger.observe(SCOPE,[ALERT],'2019-11-04',{})
    def fail(*args,**kwargs):raise OSError('disk error after reservation')
    monkeypatch.setattr(logging.getLogger('pset4.kestra.monitoring'),'warning',fail)
    with pytest.raises(OSError):notify_once(ledger,SCOPE,'2019-11-04')
    assert notify_once(AlertLedger(store),SCOPE,'2019-11-04')==[]
    assert any(e['kind']=='notification_claimed' for e in ledger.events())


def test_identity_changes_only_for_a_different_condition_or_evaluation_scope():
    original=alert_id(SCOPE,ALERT)
    assert original==alert_id(SCOPE,{**ALERT,'value':99,'threshold':2,'severity':'low'})
    for key,value in [('batch_id',2),('scenario','drift'),('model_version','6'),('run_id','r6'),('simulation_id','other')]:
        assert original!=alert_id({**SCOPE,key:value},ALERT)
    assert original!=alert_id(SCOPE,{**ALERT,'feature':'temperature'})


def test_refresh_preserves_active_conditions_but_filters_notifications(monitor_case):
    store,_=monitor_case
    cli.monitor(store,1)
    first=store.read('monitoring_clean_1.json')
    assert len(first['notifications'])==1 and len(first['alerts'])==1
    cli.monitor(store,1)
    second=store.read('monitoring_clean_1.json')
    assert second['notifications']==[] and len(second['alerts'])==1
    assert first['alerts'][0]['alert_id']==second['alerts'][0]['alert_id']


def test_snapshot_failure_before_reservation_is_retryable(monitor_case,monkeypatch):
    store,calls=monitor_case;write=store.write
    def fail(name,value):
        if name=='monitoring_clean_1.json':raise OSError('snapshot unavailable')
        return write(name,value)
    monkeypatch.setattr(store,'write',fail)
    with pytest.raises(OSError):cli.monitor(store,1)
    assert calls==[]
    assert AlertLedger(store).states(SCOPE)[0]['notification_claimed_at'] is None
    monkeypatch.setattr(store,'write',write)
    cli.monitor(store,1)
    assert len(calls)==2


def test_snapshot_failure_after_reservation_does_not_renotify(monitor_case,monkeypatch):
    store,calls=monitor_case;write=store.write;count=[0]
    def fail(name,value):
        if name=='monitoring_clean_1.json':
            count[0]+=1
            if count[0]==2:raise OSError('snapshot failed after logging')
        return write(name,value)
    monkeypatch.setattr(store,'write',fail)
    with pytest.raises(OSError):cli.monitor(store,1)
    assert len(calls)==1
    monkeypatch.setattr(store,'write',write)
    cli.monitor(store,1)
    assert len(calls)==2  # Only the not-yet-processed drift scope emits on retry.
    assert store.read('monitoring_clean_1.json')['notifications']==[]


def test_monitor_uses_partial_calibration_and_actual_observation_dates(monitor_case,monkeypatch):
    from monitoreo.deriva import reference
    store,calls=monitor_case
    cfg=cli.CONFIG
    artifact={'version':'5','run_id':'r5','query_sha256':'hash','status':'partially_validated',
      'calibration_id':'cal','feature_thresholds':{'DAYS_SINCE_FIRST_SEEN':{'warning':.1,'alert':.25}},
      'validation':[{'high_features':[]}],'age_reference':reference([0.]*1000)}
    (cfg/'psi_calibration.json').write_text(json.dumps(artifact))
    class Cursor:
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def execute(self,*args):pass
        def fetchall(self):return [(json.dumps({'DAYS_SINCE_FIRST_SEEN':669.}),.8,True,1.,'2019-11-01')]*100
        def fetchone(self):return None
    class Connection(Cursor):
        def cursor(self):return Cursor()
    monkeypatch.setattr(cli,'connect',Connection)
    cli.monitor(store,1)
    report=store.read('monitoring_clean_1.json')
    assert report['psi_calibration_status']=='partially_validated'
    assert report['features']['DAYS_SINCE_FIRST_SEEN']['psi']>.25
    assert report['features']['DAYS_SINCE_FIRST_SEEN']['decision_psi']<.1
    assert report['alerts']==[] and calls==[]
