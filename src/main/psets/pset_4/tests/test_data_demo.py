from pathlib import Path
import subprocess
import pytest
import yaml
from data_demo import run

ROOT=Path(__file__).parents[1]


def test_bounded_demo_cannot_publish_canonical_tables():
    args=run.obt_arguments({'DEMO_PUBLISH_OBT':'false'})
    assert args==['--start-date','2019-11-01','--end-date','2019-11-04','--ssd-limit','100']
    assert run.obt_arguments({})==[]
    assert run.obt_arguments({'DEMO_PUBLISH_OBT':'true'})==[]
    for env in ({'DEMO_PUBLISH_OBT':'typo'},{'DEMO_PUBLISH_OBT':'false','DEMO_SSD_LIMIT':'0'},
                {'DEMO_PUBLISH_OBT':'false','DEMO_OBT_START':'2019-12-01','DEMO_OBT_END':'2019-11-01'}):
        with pytest.raises(ValueError):run.obt_arguments(env)


def test_complete_dbt_dag_runs_with_tests_and_no_full_refresh(tmp_path,monkeypatch):
    monkeypatch.setattr(run,'DBT_PROJECT',tmp_path)
    monkeypatch.setattr(run,'check_dbt',lambda:('/bin/dbt',tmp_path/'profiles'))
    calls=[]
    monkeypatch.setattr(run.subprocess,'run',lambda args,**kw:calls.append((args,kw)))
    run.run_dbt()
    assert [c[0][1] for c in calls]==['deps','build']
    assert all('--select' not in c[0] and '--full-refresh' not in c[0] and c[1]['check'] for c in calls)


def test_dbt_failure_stops_before_successful_completion(tmp_path,monkeypatch):
    monkeypatch.setattr(run,'DBT_PROJECT',tmp_path)
    monkeypatch.setattr(run,'check_dbt',lambda:('/bin/dbt',tmp_path/'profiles'))
    calls=[]
    def fail(args,**kwargs):
        calls.append(args)
        raise subprocess.CalledProcessError(1,args)
    monkeypatch.setattr(run.subprocess,'run',fail)
    with pytest.raises(subprocess.CalledProcessError):run.run_dbt()
    assert len(calls)==1


def test_obt_bounded_mode_reaches_existing_job_with_scope(monkeypatch):
    monkeypatch.setattr(run,'check_obt',lambda:None)
    monkeypatch.setenv('DEMO_PUBLISH_OBT','false')
    calls=[];monkeypatch.setattr(run.subprocess,'run',lambda args,**kw:calls.append(args))
    run.run_obt()
    assert str(run.OBT_JOB) in calls[0] and '--ssd-limit' in calls[0]
    monkeypatch.setenv('DEMO_PUBLISH_OBT','true');run.run_obt()
    assert calls[1]==[run.sys.executable,str(run.OBT_JOB)]


def test_flow_sequences_all_sources_then_complete_dbt_then_spark():
    flow=yaml.safe_load((ROOT/'src/main/kestra/flows/datos_end_to_end.yml').read_text())
    tasks=flow['tasks'];ids=[t['id'] for t in tasks]
    assert ids==['verify_source_archives','verify_dbt_and_spark_runtimes','ingest_failure_labels',
                 'replay_smart_2018','replay_smart_2019','build_and_test_complete_dbt_project','build_and_validate_spark_obt']
    for task in tasks[2:5]:
        assert task['namespace']==flow['namespace']=='ssd_failure_prediction.pset4'
        assert task['flowId']=='bronze_ingestion' and task['wait'] and task['transmitFailed']
    assert next(i for i in flow['inputs'] if i['id']=='publish_obt')['defaults'] is True
    assert next(i for i in flow['inputs'] if i['id']=='replay_all_archives')['defaults'] is True
    assert 'replay_all_archives' in tasks[3]['inputs']['requested_start_date']
    assert not any('retry' in t for t in tasks[-2:])


def test_compose_shares_pset2_raw_without_empty_directory_fallback():
    compose=yaml.safe_load((ROOT/'docker-compose.yml').read_text())
    volume=next(v for v in compose['services']['kestra']['volumes'] if isinstance(v,dict) and v['target']=='/usr/data/landing')
    assert volume['source']=='${PSET2_RAW_DIR:-../pset_2/src/res/data/raw}'
    assert volume['read_only'] and volume['bind']['create_host_path'] is False
    kestra=compose['services']['kestra']
    assert 'build' not in kestra
    assert './src/main/kestra/flows:/workspace/kestra/flows:ro' in kestra['volumes']
    assert './src/res/logs/kestra:/tmp/kestra-wd' in kestra['volumes']
    flow=yaml.safe_load((ROOT/'src/main/kestra/flows/datos_end_to_end.yml').read_text())
    assert flow['tasks'][0]['env']['DEMO_PLAN_DIR']=='/tmp/kestra-wd'
    for service in ('kestra','dbt-ui-backend','snowpark-connect'):
        assert './src/main/python/data_demo:/workspace/data_demo:ro' in compose['services'][service]['volumes']


def test_archive_preflight_checks_all_three_inputs_before_subflows(tmp_path,monkeypatch):
    monkeypatch.setenv('LANDING_DIR',str(tmp_path))
    work=tmp_path/'work'
    work.mkdir()
    monkeypatch.setenv('DEMO_PLAN_DIR',str(work))
    monkeypatch.setenv('DEMO_PUBLISH_OBT','true')
    calls=[]
    def plan(args,**kwargs):
        assert Path(args[-1]).parent.parent==work
        calls.append(kwargs['env'])
        Path(args[-1]).write_text('[]')
    monkeypatch.setattr(run.subprocess,'run',plan)
    run.preflight()
    assert not list(work.iterdir())
    assert [e['DATASET'] for e in calls]==['failure_labels','smart_2018','smart_2019']
    assert all(e['LANDING_DIR']==str(tmp_path) for e in calls)


def test_bronze_flow_uses_shared_landing_for_planner_and_extractors():
    flow=yaml.safe_load((ROOT/'src/main/kestra/flows/bronze_ingestion.yml').read_text())
    assert flow['namespace']=='ssd_failure_prediction.pset4'
    planner=next(t for t in flow['tasks'] if t['id']=='plan_partitions')
    workers=next(t for t in flow['tasks'] if t['id']=='partition_workers')
    extractor=workers['tasks'][0]['tasks'][0]
    assert planner['env']['LANDING_DIR']==extractor['env']['LANDING_DIR']=='/usr/data/landing'
    assert extractor['env']['DATASET']=='{{ inputs.dataset }}'


def test_all_bronze_jdbc_tasks_use_pat_secret():
    flow=yaml.safe_load((ROOT/'src/main/kestra/flows/bronze_ingestion.yml').read_text())
    def tasks(items):
        for task in items:
            yield task
            yield from tasks(task.get('tasks',[]))
    queries=[t for t in tasks(flow['tasks']) if t['type']=='io.kestra.plugin.jdbc.snowflake.Query']
    assert len(queries)==9
    assert all(t['password']=="{{ secret('SNOWFLAKE_PAT') }}" for t in queries)


def test_unattended_services_share_pat_configuration():
    compose=yaml.safe_load((ROOT/'docker-compose.yml').read_text())
    services=compose['services']
    assert 'SECRET_SNOWFLAKE_PAT' in services['kestra']['environment']
    for service,key in [('dbt-ui-backend','DBT_SNOWFLAKE_PASSWORD'),('snowpark-connect','SNOWFLAKE_PASSWORD')]:
        assert services[service]['environment'][key].startswith('${SNOWFLAKE_EDA_PAT:-')
    flow=yaml.safe_load((ROOT/'src/main/kestra/flows/verificar_snowflake.yml').read_text())
    assert flow['tasks'][0]['password']=="{{ secret('SNOWFLAKE_PAT') }}"
    assert flow['tasks'][0]['sql']=='SELECT 1 AS AUTH_OK'


def test_dbt_ui_uses_current_backend_settings_and_dynamic_proxy_dns():
    compose=yaml.safe_load((ROOT/'docker-compose.yml').read_text())
    env=compose['services']['dbt-ui-backend']['environment']
    assert env['WICKD_DBT_PROJECTS_PATH']=='/workspace/dbt-projects'
    assert env['WICKD_DATA_DIR']=='/var/lib/dbt-ui'
    assert env['WICKD_DBT_VENV_DIR']=='/opt/dbt-ui/backend/.venv'
    proxy=(ROOT/'src/res/docker/custom-images/dbt-ui.nginx.conf').read_text()
    assert 'resolver 127.0.0.11' in proxy and 'proxy_pass $dbt_backend;' in proxy
    assert '/api/health' in compose['services']['dbt-ui']['healthcheck']['test'][-1]
