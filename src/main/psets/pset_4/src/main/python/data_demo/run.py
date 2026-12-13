"""Container entry points for Kestra's source -> Bronze -> dbt -> Spark demo.

Uses only the standard library. Credentials stay in each service environment.
"""
import argparse
from datetime import date
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

DBT_PROJECT=Path('/workspace/dbt-projects/ssd_failure_prediction')
OBT_JOB=Path('/opt/spark/jobs/build_mc1_obt.py')


def emit(event: str,**fields):
    print(json.dumps({'event':event,'mdc':{k:os.getenv('KESTRA_'+k.upper(),'manual')
      for k in ('execution_id','flow_id','task_id')},**fields}),flush=True)


def obt_arguments(environ: dict) -> list[str]:
    mode=environ.get('DEMO_PUBLISH_OBT','true').lower()
    if mode not in ('true','false'):raise ValueError('DEMO_PUBLISH_OBT must be true or false')
    if mode=='true':return []  # Only explicit full builds publish canonical tables.
    start=environ.get('DEMO_OBT_START','2019-11-01')
    end=environ.get('DEMO_OBT_END','2019-11-04')
    first,last=date.fromisoformat(start),date.fromisoformat(end)
    if first>last:raise ValueError('OBT start date must not follow end date')
    limit=int(environ.get('DEMO_SSD_LIMIT','100'))
    if not 1<=limit<=5000:raise ValueError('Bounded demo requires 1..5000 SSDs')
    return ['--start-date',start,'--end-date',end,'--ssd-limit',str(limit)]


def check_dbt():
    executable=shutil.which('dbt')
    if executable is None:raise RuntimeError('dbt is missing from the backend image')
    profile=Path(os.environ['DBT_PROFILES_DIR'])
    for path in (DBT_PROJECT/'dbt_project.yml',profile/'profiles.yml'):
        if not path.is_file():raise FileNotFoundError(path)
    emit('demo_dbt_ready',project=str(DBT_PROJECT),profiles=str(profile))
    return executable,profile


def run_dbt():
    executable,profile=check_dbt()
    common=['--project-dir',str(DBT_PROJECT),'--profiles-dir',str(profile)]
    # build runs every model and its tests in DAG order. Do not use --full-refresh.
    for operation in ('deps','build'):
        emit('demo_dbt_operation',operation=operation)
        subprocess.run([executable,operation,*common],check=True,cwd=DBT_PROJECT)


def check_obt():
    if not OBT_JOB.is_file():raise FileNotFoundError(OBT_JOB)
    import pyspark  # noqa: F401
    from snowflake import snowpark_connect  # noqa: F401
    emit('demo_obt_ready',job=str(OBT_JOB))


def run_obt():
    arguments=obt_arguments(os.environ)
    check_obt()
    emit('demo_obt_start',publishes_canonical=not arguments,arguments=arguments)
    subprocess.run([sys.executable,str(OBT_JOB),*arguments],check=True)
    emit('demo_obt_complete',publishes_canonical=not arguments)


def preflight():
    landing=Path(os.getenv('LANDING_DIR','/usr/data/landing'))
    prepare=Path('/workspace/kestra/flows/prepare_bronze.py')
    if not landing.is_dir():raise FileNotFoundError(landing)
    with tempfile.TemporaryDirectory(prefix='pset4-demo-plan-',dir=os.getenv('DEMO_PLAN_DIR')) as directory:
        for dataset in ('failure_labels','smart_2018','smart_2019'):
            year='2018' if dataset=='smart_2018' else '2019'
            env={**os.environ,'DATASET':dataset,'LANDING_DIR':str(landing),
                 'START_DATE':os.getenv('DEMO_'+year+'_START','') if dataset!='failure_labels' else '',
                 'END_DATE':os.getenv('DEMO_'+year+'_END','') if dataset!='failure_labels' else ''}
            output=Path(directory)/(dataset+'.json')
            subprocess.run([sys.executable,str(prepare),'plan',str(output)],env=env,check=True)
            plan=json.loads(output.read_text())
            emit('demo_source_ready',dataset=dataset,landing=str(landing),partitions=len(plan))
    # Validate mode before any subflow performs database writes.
    emit('demo_mode_ready',publishes_canonical=not obt_arguments(os.environ))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=['preflight','check-dbt','check-obt','dbt','obt'])
    args=parser.parse_args()
    {'preflight':preflight,'check-dbt':check_dbt,'check-obt':check_obt,'dbt':run_dbt,'obt':run_obt}[args.command]()


if __name__=='__main__':main()
