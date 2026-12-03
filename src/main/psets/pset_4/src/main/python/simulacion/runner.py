"""Chronological orchestration with a hard gate before every truth read."""
from datetime import date,timedelta
from concurrent.futures import ThreadPoolExecutor
import os
import hashlib
import json
import logging
from pathlib import Path
from operational.json import canonical_json
from operational.logging import bind_context
from simulacion.batches import build_batches
from simulacion.drift import SCENARIOS,alter_inputs,DRIFT_BATCH,DRIFT_FEATURE,DRIFT_OFFSET_DAYS


def initialize(repo,client,store,simulation_id,disk_limit):
    current=store.read('manifest.json')
    if current:
        if current['config']['disk_limit']!=disk_limit or current['config']['source']!=repo.source:
            raise ValueError('Use a new simulation id for a changed cohort or source')
        repo.save_lots(current)
        return current
    contract=client.contract()
    config={'disk_limit':disk_limit,'source':repo.source,'contract':contract,
            'cohort_selection':'SHA256(SSD_KEY), independent of labels',
            'batch_partition':'eight consecutive periods balanced by observed dates, preserving gaps',
            'drift':{'batch_id':DRIFT_BATCH,'feature':DRIFT_FEATURE,'add_days':DRIFT_OFFSET_DAYS}}
    counts=repo.freeze_features(simulation_id,contract['columns'],disk_limit)
    batches=[]
    for batch in build_batches(observation_dates=counts):
        days=[batch.start+timedelta(days=i) for i in range((batch.end-batch.start).days+1)]
        expected=sum(counts.get(day.isoformat(),0) for day in days)
        if not expected:
            raise ValueError('Cohort yields an empty batch; increase disk_limit')
        batches.append({**batch.to_dict(),'expected_rows':expected,'scored':False})
    manifest={'simulation_id':simulation_id,'config':config,'batches':batches,
              'clock':'2019-10-31','evaluated':[]}
    repo.save_lots(manifest)
    store.write('manifest.json',manifest)
    return manifest


def _journaled(root,simulation_id,batch_id):
    existing={}
    for folder in ('pending','processed'):
        for path in (Path(root)/folder).rglob('*.jsonl'):
            try:value=json.loads(path.read_text())
            except FileNotFoundError:continue  # Concurrent normal ingestion may archive it.
            context=value.get('simulation',{})
            if context.get('simulation_id')==simulation_id and context.get('batch_id')==batch_id:
                key=(context['scenario'],context['ssd_key'],context['observation_date'])
                existing.setdefault(key,value['output'])
    return existing


def predict_batch(repo,client,store,batch_id,transactions_root):
    manifest=store.read('manifest.json')
    if manifest is None:raise ValueError('Initialize simulation first')
    batch=manifest['batches'][batch_id-1]
    if any(not b['scored'] for b in manifest['batches'][:batch_id-1]):
        raise ValueError('Batches must be scored chronologically')
    if batch['scored']:return 0
    if batch['end'] < manifest['clock']:
        raise ValueError('Simulated clock cannot move backwards to score a new batch')
    contract=manifest['config']['contract']
    existing=repo.scored_ids(manifest['simulation_id'],batch_id)
    existing.update(_journaled(transactions_root,manifest['simulation_id'],batch_id))
    workers=int(os.getenv('SIMULATION_PREDICTION_WORKERS','1'))
    if not 1<=workers<=16:raise ValueError('Prediction workers must be between 1 and 16')
    calls=0;rows=0
    def send(altered,context,request_id):
        with bind_context(simulation_id=manifest['simulation_id'],batch_id=batch_id,scenario=context['scenario']):
            return client.predict(altered,context,contract,request_id)
    # Keep at most one wave in memory. Wait for in-flight requests before releasing the
    # simulation lock on failure; retry discovers every successful durable transaction.
    with ThreadPoolExecutor(max_workers=workers) as executor:
        pending=[]
        for ssd,observation,inputs in repo.feature_rows(manifest['simulation_id'],batch):
            rows+=1
            for scenario in SCENARIOS:
                key=(scenario,ssd,observation)
                if key in existing:
                    previous=existing[key]
                    if previous['version_modelo']!=contract['version'] or previous['run_id']!=contract['run_id']:
                        raise ValueError('A replay would mix model versions')
                    continue
                altered=alter_inputs(inputs,scenario,batch_id)
                context={'simulation_id':manifest['simulation_id'],'batch_id':batch_id,'scenario':scenario,
                         'ssd_key':ssd,'observation_date':observation,'simulated_at':batch['end']}
                request_id=hashlib.sha256(canonical_json(context).encode()).hexdigest()
                pending.append(executor.submit(send,altered,context,request_id))
                calls+=1
                if len(pending)>=workers:
                    for future in pending:future.result()
                    pending=[]
        for future in pending:future.result()
    if rows!=batch['expected_rows']:raise ValueError('Frozen source row count changed')
    batch['scored']=True
    manifest['clock']=max(manifest['clock'],batch['end'])
    repo.mark_scored(manifest['simulation_id'],batch_id)
    store.write('manifest.json',manifest)
    logging.getLogger('pset4.kestra.simulation').info('batch_scored',extra={'rows':rows})
    return calls


def evaluate_due(repo,store,as_of):
    from simulacion.metrics import evaluate_histories
    manifest=store.read('manifest.json')
    if manifest is None:raise ValueError('Initialize simulation first')
    as_of=max(as_of,date.fromisoformat(manifest['clock']))
    manifest['clock']=as_of.isoformat()
    ready=[b for b in manifest['batches'] if b['scored'] and date.fromisoformat(b['available_on'])<=as_of]
    evaluations=store.read('evaluations.json',[])
    contract=manifest['config']['contract']
    for batch in ready:
        prefix=manifest['batches'][:batch['batch_id']]
        if any(not b['scored'] for b in prefix):raise ValueError('Incomplete mature prefix')
        expected=sum(b['expected_rows'] for b in prefix)
        for scenario in SCENARIOS:
            key=f"{scenario}:{batch['batch_id']}"
            if key in manifest['evaluated']:continue
            # This is the first place in the production flow where targets may be read.
            frame=repo.labeled_prefix(manifest,batch,scenario,as_of)
            if len(frame)!=expected:raise ValueError('Prediction ingestion incomplete or source join changed')
            if (set(frame.VERSION_MODELO)!={contract['version']} or set(frame.RUN_ID)!={contract['run_id']}
                    or any(abs(float(v)-contract['umbral'])>1e-12 for v in frame.UMBRAL)):
                raise ValueError('Mixed model identity/threshold in evaluation')
            metrics=evaluate_histories(frame,contract['umbral'],batch['batch_id'])
            repo.save_evaluation(manifest,batch,scenario,as_of,metrics)
            evaluations.append({'batch_id':batch['batch_id'],'scenario':scenario,'as_of':as_of.isoformat(),**metrics})
            manifest['evaluated'].append(key)
            store.write('evaluations.json',evaluations)
            store.write('manifest.json',manifest)
    store.write('manifest.json',manifest)
    logging.getLogger('pset4.kestra.simulation').info('maturity_checkpoint',extra={'rows':len(ready)})
    return evaluations
