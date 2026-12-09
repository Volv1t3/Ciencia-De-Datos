"""Expected-version guarded alias transitions with durable intent/commit history."""
from datetime import datetime,timezone
from pathlib import Path
from uuid import uuid4
import fcntl
import json
import math
import os
from operational.json import canonical_json
from operational.filesystem import sync_directory
from retraining.promocion import decide

class Transitions:
    def __init__(self,client,directory,bindings):
        self.client=client;self.directory=Path(directory);self.directory.mkdir(parents=True,exist_ok=True)
        self.journal=self.directory/'transitions.jsonl';self.bindings=bindings

    def _append(self,event):
        with self.journal.open('a') as stream:
            stream.write(canonical_json(event)+'\n');stream.flush();os.fsync(stream.fileno())
        sync_directory(self.directory,'kestra')

    def _change(self,name,alias,target,expected,purpose,evidence=None,operation_id=None):
        with (self.directory/'.alias.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            history=[json.loads(line) for line in self.journal.read_text().splitlines()] if self.journal.exists() else []
            if operation_id:
                prior = next((e for e in reversed(history) if e['state'] == 'committed'
                              and e.get('operation_id') == operation_id and e['alias'] == alias
                              and e['model_name'] == name), None)
                if prior:
                    if prior['target_version'] != str(target) or prior['purpose'] != purpose:
                        raise ValueError('Operation ID reused for a different transition')
                    return prior
            latest=next((e for e in reversed(history) if e['model_name']==name and e['alias']==alias),None)
            if latest and latest['state'] in ('prepared','unconfirmed','conflict'):raise ValueError('Reconcile unconfirmed alias transition first')
            current=self.client.alias(name,alias)
            actual=str(current['version']) if current else None
            if actual!=expected:raise ValueError('Alias changed since evaluation; refusing stale transition')
            if purpose=='rollback':
                history=[json.loads(line) for line in self.journal.read_text().splitlines()]
                latest=next((e for e in reversed(history) if e['state']=='committed' and e['model_name']==name and e['alias']==alias),None)
                if latest is None or latest['id']!=evidence['reverts_transition']:raise ValueError('Rollback history changed concurrently')
            version=self.client.version(name,target)
            if version.get('status','READY')!='READY':raise ValueError('Target registry version is not READY')
            event={'id':str(uuid4()),'timestamp':datetime.now(timezone.utc).isoformat(),
              'model_name':name,'alias':alias,'previous_version':actual,
              'previous_run_id':current['run_id'] if current else None,'target_version':str(target),
              'target_run_id':version['run_id'],'purpose':purpose,'evidence':evidence or {},
              'operation_id':operation_id}
            self._append({**event,'state':'prepared'})
            try:
                self.client.set_alias(name,alias,target)
                after=self.client.alias(name,alias)
                if after is None or str(after['version'])!=str(target):raise ValueError('Alias read-back mismatch')
            except Exception:
                try:
                    confirmed=self.client.alias(name,alias)
                except Exception:
                    confirmed=None
                if confirmed is None or str(confirmed['version'])!=str(target):
                    self._append({**event,'state':'unconfirmed'})
                    raise
                event['acknowledgement_lost']=True
            self._append({**event,'state':'committed'})
            return event

    def stage_challenger(self, name, version, run_id, expected, operation_id):
        registered = self.client.version(name, version)
        if registered['run_id'] != run_id:
            raise ValueError('Challenger registry/run mismatch')
        return self._change(name, 'challenger', version, expected, 'retraining_challenger',
                            {'run_id': run_id}, operation_id)

    def promote(self,champion,challenger,csv_path,alias='champion',operation_id=None):
        decision=decide(champion,challenger,csv_path)
        if not decision['eligible']:raise ValueError('Promotion rejected by economic rule')
        for evaluation in (champion,challenger):
            registered=self.client.version(evaluation.model_name,evaluation.version)
            if registered['run_id']!=evaluation.run_id:raise ValueError('Evaluation/registry run mismatch')
            data=self.client.run(evaluation.run_id)['data']
            params={r['key']:r['value'] for r in data['params']};tags={r['key']:r['value'] for r in data['tags']}
            metrics={r['key']:r['value'] for r in data['metrics']}
            if params.get('origen')!=evaluation.cv_model or tags.get('corrida_cv')!=self.bindings['cv_runs'][evaluation.cv_model]:raise ValueError('CV/registry provenance mismatch')
            if params.get('entrenamiento','').split()[-1:]!=[evaluation.training_end]:raise ValueError('Training cutoff provenance mismatch')
            if not math.isclose(metrics['presupuesto_alertas_por_1000'],evaluation.budget_per_1000,rel_tol=1e-9,abs_tol=1e-12):raise ValueError('Evaluated budget differs from registered operating policy')
            threshold=metrics['tau_operacion']
            if not math.isfinite(threshold) or not 0 <= threshold <= 1:
                raise ValueError('Invalid registered serving threshold')
            if evaluation is challenger and (evaluation.operating_threshold is None or not math.isclose(
                    threshold, evaluation.operating_threshold, rel_tol=1e-9, abs_tol=1e-12)):
                raise ValueError('Evaluated policy is not the registered serving threshold')
        if decision['cv']['source_sha256']!=self.bindings['csv_sha256']:raise ValueError('CV source differs from reviewed reference')
        return self._change(champion.model_name,alias,challenger.version,champion.version,'promotion',decision,operation_id)

    def rollback(self,name,alias,expected):
        events=[json.loads(line) for line in self.journal.read_text().splitlines()] if self.journal.exists() else []
        previous=next((e for e in reversed(events) if e['state']=='committed' and e['model_name']==name and e['alias']==alias),None)
        if previous is None or previous['target_version']!=expected or previous['previous_version'] is None:raise ValueError('No matching durable previous version to restore')
        target=self.client.version(name,previous['previous_version'])
        if target['run_id']!=previous.get('previous_run_id'):raise ValueError('Previous version/run provenance is missing or differs from registry')
        return self._change(name,alias,previous['previous_version'],expected,'rollback',{'reverts_transition':previous['id']})

    def reconcile(self,name,alias):
        with (self.directory/'.alias.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            history=[json.loads(line) for line in self.journal.read_text().splitlines()] if self.journal.exists() else []
            event=next((e for e in reversed(history) if e['model_name']==name and e['alias']==alias),None)
            if event is None:raise ValueError('No transition to reconcile')
            if event['state'] not in ('prepared','unconfirmed','conflict'):return event
            current=self.client.alias(name,alias);version=str(current['version']) if current else None
            state='committed' if version==event['target_version'] else 'aborted' if version==event['previous_version'] else 'conflict'
            result={**event,'state':state,'reconciled_at':datetime.now(timezone.utc).isoformat(),'registry_version':version}
            self._append(result)
            if state=='conflict':raise ValueError('Registry matches neither side of the transition; inspect external changes')
            return result

    def demonstrate(self,name,alias,target,expected):
        if not alias.startswith('pset4_rollback_demo_'):raise ValueError('Demonstration must use an isolated alias')
        return self._change(name,alias,target,expected,'rollback_demonstration')
