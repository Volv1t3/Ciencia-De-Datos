"""Kestra reference extraction and idempotent batch monitoring."""
import argparse
import hashlib
import json
import logging
import os
from pathlib import Path
import numpy as np
import requests
import yaml
from kestra_ingestion.connection import connect,operations_namespace
from operational.json import canonical_json
from operational.logging import configure_logging,bind_context,current_context
from simulacion.storage import Store
from simulacion.queries import feature_query
from monitoreo.deriva import reference,compare
from monitoreo.assessment import assess
from monitoreo.alert_lifecycle import AlertLedger
from monitoreo.notifications import notify_once
from monitoreo.linaje import monitored_lineage, bound_calibration
from registry.client import Client

ROOT=Path(os.getenv('SIMULATIONS_DIR','/workspace/simulations'))
CONFIG=Path(os.getenv('MONITORING_CONFIG_DIR','/app/monitoring-config'))


def create_reference(store):
    manifest=store.read('manifest.json');contract=manifest['config']['contract']
    existing=store.read('monitoring_reference.json')
    if existing:
        if existing['run_id']!=contract['run_id']:raise ValueError('Frozen reference mismatch')
        return existing
    cv = json.loads((CONFIG / 'cv.json').read_text())
    bindings = {}
    if cv['run_id'] != contract['run_id']:
        config = Path(os.getenv('REGISTRY_CONFIG_DIR', '/app/registry-config'))
        bindings = json.loads((config / 'reference.json').read_text())
    lineage = monitored_lineage(Client(os.getenv('MLFLOW_REGISTRY_URI', 'http://127.0.0.1:5050')),
                                contract, cv, bindings)
    start, end = lineage['window']
    query=feature_query(manifest['config']['source'],contract['columns'],128)
    query=query.replace("'2019-11-01'::DATE AND '2019-11-30'::DATE",f"'{start}'::DATE AND '{end}'::DATE")
    query+=" ORDER BY SHA2(SSD_KEY || TO_VARCHAR(OBSERVATION_DATE),256) LIMIT 2048"
    with connect() as conn:
        with conn.cursor() as c:
            c.execute(query); rows=c.fetchall(); names=[x[0] for x in c.description];query_id=c.sfqid
    frame=[dict(zip(names,r)) for r in rows]
    result={'version':contract['version'],'run_id':contract['run_id'],'rows':len(rows),
      **lineage,
      'sampling':'128 hash-selected SSDs, then 2048 hash-selected SSD-days; clustered distribution approximation, not exact fitted sample',
      'query_id':query_id,'query_sha256':hashlib.sha256(query.encode()).hexdigest(),
      'features':{name:reference([r[name] for r in frame]) for name in contract['columns']}}
    store.write('monitoring_reference.json',result)
    return result


def monitor(store, batch_id):
    manifest=store.read('manifest.json');ref=store.read('monitoring_reference.json')
    if not ref:raise ValueError('Create and review training reference first')
    if any(ref[k]!=manifest['config']['contract'][k] for k in ('version','run_id')):raise ValueError('Reference/model mismatch')
    ledger=AlertLedger(store)
    config=yaml.safe_load((CONFIG/'alertas.yml').read_text())
    calibration_path=CONFIG/'psi_calibration.json'
    calibration = None
    calibration_status = 'uncalibrated_default'
    if calibration_path.exists():
        calibration, calibration_status = bound_calibration(json.loads(calibration_path.read_text()), ref)
        if calibration:
            config = {**config, 'feature_thresholds': calibration['feature_thresholds']}
    if config.get('notification_policy','never_renotify')!='never_renotify':raise ValueError('Only never_renotify is supported')
    ns=operations_namespace();identity=manifest['simulation_id']
    with connect() as conn:
        with conn.cursor() as c:
            c.execute(f'''CREATE TABLE IF NOT EXISTS {ns}.MONITOREO
              (SIMULATION_ID VARCHAR,SCENARIO VARCHAR,BATCH_ID INTEGER,MODEL_VERSION VARCHAR,
               RUN_ID VARCHAR,REPORT VARIANT,UPDATED_AT TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP())''')
            for scenario in ('clean','drift'):
                c.execute(f'''SELECT ENTRADAS,PROBABILIDAD,DECISION,LATENCIA_MS,OBSERVATION_DATE FROM {ns}.AUDITORIA_CLASIFICACIONES
                 WHERE SIMULATION_ID=%s AND SCENARIO=%s AND BATCH_ID=%s
                 QUALIFY ROW_NUMBER() OVER(PARTITION BY SSD_KEY,OBSERVATION_DATE ORDER BY TIMESTAMP_UTC,ID_PREDICCION)=1''',(identity,scenario,batch_id))
                rows=c.fetchall()
                if not rows:raise ValueError('No ingested batch predictions')
                inputs=[json.loads(r[0]) if isinstance(r[0],str) else r[0] for r in rows]
                features={name:compare(b,[v[name] for v in inputs]) for name,b in ref['features'].items()}
                if calibration:
                    from monitoreo.calibration import apply
                    features=apply(features,inputs,[str(r[4]) for r in rows],calibration)
                # Observed train min/max is diagnostic, not a new serving contract.
                for name,b in ref['features'].items():
                    finite=[v for v in b['values'] if v is not None]
                    values=[v[name] for v in inputs if v[name] is not None]
                    lower,upper=(min(finite),max(finite)) if finite else (None,None)
                    features[name]['outside_reference_range_fraction']=sum(v<lower or v>upper for v in values)/len(inputs) if finite else None
                c.execute(f'SELECT METRICS FROM {ns}.SIMULACION_EVALUACIONES WHERE SIMULATION_ID=%s AND SCENARIO=%s AND BATCH_ID=%s',(identity,scenario,batch_id))
                evaluation=c.fetchone();performance=json.loads(evaluation[0]) if evaluation else None
                scores=np.array([r[1] for r in rows]);latency=[r[3] for r in rows]
                cv=ref['cv']
                window_reference=store.read('monitoring_cv_windows.json')
                if window_reference:
                    from monitoreo.cv_windows import select_window
                    cv=select_window(window_reference,manifest,batch_id,cv)
                business_path=CONFIG/'business_cv.json'
                business_cv=json.loads(business_path.read_text()) if business_path.exists() else None
                report={'psi_calibration_id':calibration['calibration_id'] if calibration else None,
                    'psi_calibration_status':calibration_status,
                    'business_cv_reference':business_cv,'business_cv_comparable':False,
                    'business_cv_reason':'two_month_budget_policy_vs_prefix_fixed_threshold; CSV has no run binding',
                    'cv_reference':cv,'rows':len(rows),'features':features,'mature_performance':performance,
                    'score_histogram':np.histogram(scores,bins=np.linspace(0,1,11))[0].tolist(),
                    'positive_decision_rate':sum(bool(r[2]) for r in rows)/len(rows),
                    'negative_decision_rate':sum(not bool(r[2]) for r in rows)/len(rows),
                    'latency_p50_ms':float(np.quantile(latency,.5)),'latency_p95_ms':float(np.quantile(latency,.95)),
                    'reference_query_sha256':ref['query_sha256'],
                    **assess(features,performance,cv,len(rows),ref['rows'],config)}
                scope={'simulation_id':identity,'scenario':scenario,'batch_id':batch_id,
                       'model_version':ref['version'],'run_id':ref['run_id']}
                with bind_context(**scope):
                    lifecycle=ledger.observe(scope,report['alerts'],manifest['clock'],current_context())
                report.update(context=scope,logical_at=manifest['clock'],alert_lifecycle=lifecycle,
                              alerts=[a for a in lifecycle if a['status']=='active'],notifications=[],
                              notification_policy='never_renotify')
                c.execute(f'''MERGE INTO {ns}.MONITOREO t USING
                  (SELECT %s SIMULATION_ID,%s SCENARIO,%s BATCH_ID,%s MODEL_VERSION,%s RUN_ID,PARSE_JSON(%s) REPORT) s
                  ON t.SIMULATION_ID=s.SIMULATION_ID AND t.SCENARIO=s.SCENARIO AND t.BATCH_ID=s.BATCH_ID
                  WHEN MATCHED THEN UPDATE SET REPORT=s.REPORT,MODEL_VERSION=s.MODEL_VERSION,RUN_ID=s.RUN_ID,UPDATED_AT=CURRENT_TIMESTAMP()
                  WHEN NOT MATCHED THEN INSERT(SIMULATION_ID,SCENARIO,BATCH_ID,MODEL_VERSION,RUN_ID,REPORT)
                  VALUES(s.SIMULATION_ID,s.SCENARIO,s.BATCH_ID,s.MODEL_VERSION,s.RUN_ID,s.REPORT)''',
                  (identity,scenario,batch_id,ref['version'],ref['run_id'],canonical_json(report)))
                store.write(f'monitoring_{scenario}_{batch_id}.json',report)
                report['notifications']=notify_once(ledger,scope,manifest['clock'])
                report['alert_lifecycle']=ledger.states(scope)
                report['alerts']=[a for a in report['alert_lifecycle'] if a['status']=='active']
                # Dispatch reservations are authoritative in SQLite even if this refresh fails.
                c.execute(f'''UPDATE {ns}.MONITOREO SET REPORT=PARSE_JSON(%s),UPDATED_AT=CURRENT_TIMESTAMP()
                  WHERE SIMULATION_ID=%s AND SCENARIO=%s AND BATCH_ID=%s''',
                  (canonical_json(report),identity,scenario,batch_id))
                store.write(f'monitoring_{scenario}_{batch_id}.json',report)
                with bind_context(**scope):
                    logging.getLogger('pset4.kestra.monitoring').info('batch_monitored',extra={'rows':len(rows)})


def main():
    parser=argparse.ArgumentParser();parser.add_argument('command',choices=['reference','batch','all']);args=parser.parse_args()
    configure_logging('kestra',os.getenv('KESTRA_LOG_DIR','/var/log/pset4/kestra'))
    store=Store(ROOT,os.environ['SIMULATION_ID'])
    with bind_context(execution_id=os.getenv('KESTRA_EXECUTION_ID','manual'),flow_id=os.getenv('KESTRA_FLOW_ID','manual'),task_id=os.getenv('KESTRA_TASK_ID',args.command),simulation_id=os.environ['SIMULATION_ID']):
        if args.command=='reference':create_reference(store)
        elif args.command=='batch':monitor(store,int(os.environ['SIMULATION_BATCH_ID']))
        else:
            for batch in store.read('manifest.json')['batches']:monitor(store,batch['batch_id'])

if __name__=='__main__':main()
