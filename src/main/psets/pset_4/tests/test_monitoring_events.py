import json
from pathlib import Path
import sqlite3
import sys
import pytest
from operational.logging import bind_context
from simulacion.storage import Store
from monitoreo.alert_lifecycle import AlertLedger
from monitoreo.events import read_events,event_metrics
from monitoreo.exporter import Collector
from retraining.events import TrainingJournal


@pytest.fixture
def case(tmp_path):
    store=Store(tmp_path,'events')
    store.write('manifest.json',{'simulation_id':'events','config':{'contract':{'version':'5','run_id':'model'}}})
    scope={'simulation_id':'events','scenario':'clean','batch_id':1,'model_version':'5','run_id':'model'}
    return store,scope


def test_alert_feed_preserves_ids_real_time_and_logical_time_after_restart(case,monkeypatch):
    store,scope=case;ledger=AlertLedger(store)
    alert={'metric':'psi','feature':'age','value':.5}
    ledger.observe(scope,[alert],'2019-11-04',{'execution_id':'actual','flow_id':'monitoreo','task_id':'monitor_batch'})
    first=read_events(store.directory)
    ledger.observe(scope,[alert],'2019-12-04',{})
    ledger.claim(ledger.states(scope)[0]['alert_id'],'2019-12-04',{})
    assert read_events(store.directory)==first  # Neither refresh nor delivery reservation creates a marker.
    assert first[0]['kind']=='alert.detected' and first[0]['execution_id']=='actual'
    assert first[0]['logical_at']=='2019-11-04' and first[0]['occurred_at']>1700000000
    ledger.observe(scope,[],'2019-12-04',{})
    events=read_events(store.directory)
    assert [e['kind'] for e in events]==['alert.detected','alert.resolved']
    assert events[0]['alert_id']==events[1]['alert_id'] and events[0]['event_id']!=events[1]['event_id']
    assert read_events(store.directory)==read_events(store.directory)
    monkeypatch.setenv('SIMULATIONS_DIR',str(store.directory.parent));monkeypatch.setenv('MONITORING_SIMULATION_ID','events')
    a=next(m for m in Collector().collect() if m.name=='pset4_event_timestamp_seconds')
    b=next(m for m in Collector().collect() if m.name=='pset4_event_timestamp_seconds')
    assert a.samples==b.samples and len(a.samples)==2
    assert a.samples[0].value==events[0]['occurred_at']


def test_imported_legacy_alerts_are_not_new_detection_markers(case):
    store,scope=case
    store.write('monitoring_clean_1.json',{'alerts':[{'metric':'psi','feature':'age','value':.5}]})
    ledger=AlertLedger(store)
    assert len(ledger.events())==1 and read_events(store.directory)==[]


def test_read_only_exporter_does_not_create_or_mutate_database(case):
    store,_=case
    assert read_events(store.directory)==[] and not (store.directory/'monitoring.sqlite3').exists()
    TrainingJournal(store)
    db=store.directory/'monitoring.sqlite3';before=db.read_bytes()
    assert read_events(store.directory)==[] and db.read_bytes()==before
    assert list(event_metrics(store.directory,'another'))[0].samples==[]


@pytest.mark.parametrize('code,kind',[(0,'training.completed'),(3,'training.failed')])
def test_actual_training_process_is_recorded_once_and_survives_restart(case,tmp_path,code,kind):
    store,scope=case
    marker=tmp_path/'actual_invocation'
    command=[sys.executable,'-c',f'from pathlib import Path;Path({str(marker)!r}).write_text("executed");raise SystemExit({code})']
    with bind_context(execution_id='kestra-real',flow_id='reentrenamiento',task_id='train'):
        assert TrainingJournal(store).run('attempt-1',command,scope=scope,logical_at='2019-12-30',training_run_id='new-run')==code
    marker.unlink()
    assert TrainingJournal(store).run('attempt-1',command,scope=scope,logical_at='2019-12-30',training_run_id='new-run')==code
    assert not marker.exists()  # A repeated wrapper invocation cannot restart the same attempt.
    events=read_events(store.directory)
    assert [e['kind'] for e in events]==['training.started',kind]
    assert events[1]['training_run_id']=='new-run' and events[0]['execution_id']=='kestra-real'
    assert events[0]['run_id']=='model'  # Triggering model is distinct from the new training run.
    assert events[0]['event_id']!=events[1]['event_id']
    ledger=AlertLedger(store)  # Training may initialize the shared file before monitoring.
    assert ledger.events()==[] and len(read_events(store.directory))==2


def test_training_launch_failure_is_terminal_and_no_registry_action_is_exported(case):
    store,_=case
    with pytest.raises(FileNotFoundError):TrainingJournal(store).run('attempt',['/no/such/trainer'])
    events=read_events(store.directory)
    assert [e['kind'] for e in events]==['training.started','training.failed']
    assert events[-1]['error_type']=='FileNotFoundError'
    assert TrainingJournal(store).run('attempt',['/no/such/trainer'])==1
    assert all(e['kind'].startswith('training.') for e in events)


def test_attempt_id_cannot_be_reused_for_a_different_command(case):
    store,_=case;journal=TrainingJournal(store)
    assert journal.run('attempt',[sys.executable,'-c','pass'])==0
    with pytest.raises(ValueError,match='different request'):journal.run('attempt',[sys.executable,'-c','exit(1)'])


def test_interrupted_training_is_not_silently_restarted(case):
    store,_=case;journal=TrainingJournal(store)
    # An abrupt worker death leaves running state and must not silently restart.
    command=[sys.executable,'-c','pass']
    journal.run('attempt',command)
    with journal.transaction() as db:db.execute("UPDATE training_runs SET state='running',returncode=NULL")
    with pytest.raises(RuntimeError,match='interrupted'):journal.run('attempt',command)


def test_dashboard_uses_one_original_timestamp_per_event():
    path=Path(__file__).parents[1]/'src/main/grafana/dashboards/batch-monitoring.json'
    if not path.exists():path=Path('/app/dashboard.json')
    annotations=json.loads(path.read_text())['annotations']['list']
    assert len(annotations)==2
    for a in annotations:
        assert a['useValueForTime'] is True and '* 1000' in a['expr']
        assert '${__from}' in a['expr'] and '${__to}' in a['expr']
        assert 'pset4_batch_alerts' not in a['expr'] and '{{event_id}}' in a['textFormat']
        assert 'simulation=~"$simulation"' in a['expr']


def test_kestra_training_entrypoint_records_real_process_and_context(case,monkeypatch):
    from retraining.run import main
    store,_=case
    monkeypatch.setenv('SIMULATIONS_DIR',str(store.directory.parent));monkeypatch.setenv('SIMULATION_ID','events')
    monkeypatch.setenv('KESTRA_LOG_DIR',str(store.directory/'logs'))
    monkeypatch.setenv('KESTRA_EXECUTION_ID','execution');monkeypatch.setenv('KESTRA_FLOW_ID','real-training');monkeypatch.setenv('KESTRA_TASK_ID','train')
    monkeypatch.setattr(sys,'argv',['run','--attempt-id','a','--batch-id','1','--scenario','clean',
      '--training-run-id','new-run','--',sys.executable,'-c','pass'])
    assert main()==0
    events=read_events(store.directory)
    assert len(events)==2 and events[0]['flow_id']=='real-training'
    assert events[1]['model_version']=='5' and events[1]['training_run_id']=='new-run'


def test_read_only_feed_exports_only_selected_simulation(case):
    store,scope=case
    ledger=AlertLedger(store)
    ledger.observe(scope,[{'metric':'psi','feature':'age','value':.5}],'2019-11-04',{})
    assert list(event_metrics(store.directory,'different-simulation'))[0].samples==[]


def test_training_run_created_inside_command_is_attached_only_when_known(case,tmp_path):
    store,_=case;metadata=tmp_path/'new_run.json'
    content=json.dumps({'run_id':'created-by-trainer'})
    command=[sys.executable,'-c',f'from pathlib import Path;Path({str(metadata)!r}).write_text({content!r})']
    assert TrainingJournal(store).run('attempt',command,metadata_path=metadata)==0
    events=read_events(store.directory)
    assert events[0]['training_run_id']=='' and events[1]['training_run_id']=='created-by-trainer'


def test_missing_run_metadata_does_not_falsify_successful_training_outcome(case,tmp_path):
    store,_=case
    assert TrainingJournal(store).run('attempt',[sys.executable,'-c','pass'],metadata_path=tmp_path/'missing.json')==0
    event=read_events(store.directory)[-1]
    assert event['kind']=='training.completed' and event['training_run_id']==''
    assert event['metadata_error']=='FileNotFoundError'


def test_stale_trainer_metadata_is_rejected_before_launch(case,tmp_path):
    store,_=case;metadata=tmp_path/'old.json';metadata.write_text('{"run_id":"old-run"}')
    with pytest.raises(ValueError,match='fresh run metadata'):
        TrainingJournal(store).run('new-attempt',[sys.executable,'-c','pass'],metadata_path=metadata)
    assert read_events(store.directory)==[]
