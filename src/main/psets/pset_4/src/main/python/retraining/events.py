"""Durable events around real training processes, separate from registry transitions."""
from contextlib import contextmanager,closing
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
from operational.filesystem import sync_directory
from operational.json import canonical_json
from operational.logging import current_context


class TrainingJournal:
    def __init__(self,store):
        self.store=store;self.path=store.directory/'monitoring.sqlite3'
        with self.transaction() as db:
            db.execute('''CREATE TABLE IF NOT EXISTS training_runs
              (training_execution_id TEXT PRIMARY KEY,request TEXT NOT NULL,state TEXT NOT NULL,returncode INTEGER)''')
            db.execute('''CREATE TABLE IF NOT EXISTS training_events
              (event_id TEXT PRIMARY KEY,kind TEXT NOT NULL,occurred_at REAL NOT NULL,payload TEXT NOT NULL)''')
        sync_directory(store.directory,'kestra')

    @contextmanager
    def transaction(self):
        with closing(sqlite3.connect(self.path,timeout=30)) as db:
            db.row_factory=sqlite3.Row
            db.execute('PRAGMA synchronous=FULL')
            with db:
                db.execute('BEGIN IMMEDIATE')
                yield db

    @staticmethod
    def event(db,identity,kind,body):
        event_id=hashlib.sha256(canonical_json(['training',identity,kind]).encode()).hexdigest()
        db.execute('INSERT INTO training_events VALUES (?,?,?,?)',
                   (event_id,kind,datetime.now(timezone.utc).timestamp(),canonical_json(body)))

    def run(self,identity: str,command: list[str],*,scope: dict|None=None,
            logical_at: str|None=None,training_run_id: str='',metadata_path: Path|None=None, reattach: bool=False) -> int:
        """Run once per attempt ID. Retries return a finished attempt's exit code.

        A running attempt can reattach only when the executor deduplicates its own work.
        Scope describes the triggering batch/model, not the new model being trained.
        """
        if not identity or not command:raise ValueError('Training attempt ID and command are required')
        manifest=self.store.read('manifest.json')
        body={**(scope or {}),'simulation_id':manifest['simulation_id'],
              'training_execution_id':identity,'training_run_id':training_run_id,
              'logical_at':logical_at,**{k:current_context().get(k,'') for k in ('execution_id','flow_id','task_id')}}
        request=canonical_json({'command_sha256':hashlib.sha256(canonical_json(command).encode()).hexdigest(),
                                'scope':scope or {},'logical_at':logical_at,'training_run_id':training_run_id,
                                'metadata_path':str(metadata_path) if metadata_path else None})
        with self.transaction() as db:
            old=db.execute('SELECT * FROM training_runs WHERE training_execution_id=?',(identity,)).fetchone()
            if old:
                if old['request'] != request:
                    raise ValueError('Training attempt ID reused for a different request')
                if old['state'] != 'running':
                    return old['returncode']
                if not reattach:
                    raise RuntimeError('Training attempt already running or interrupted; investigate before a new attempt')
            else:
                if metadata_path is not None and metadata_path.exists():
                    raise ValueError('New training attempt requires a fresh run metadata output path')
                db.execute('INSERT INTO training_runs VALUES (?,?,?,NULL)', (identity, request, 'running'))
                self.event(db, identity, 'training.started', body)
        try:
            code=subprocess.run(command,check=False).returncode
        except BaseException as error:
            if not reattach:
                self.finish(identity,1,{**body,'error_type':type(error).__name__})
            raise
        if reattach and code == 75:
            return code  # El transporte se cortó; el entrenador puede seguir trabajando.
        if metadata_path is not None:
            try:
                metadata=json.loads(metadata_path.read_text())
                run_id=metadata['run_id']
                if not isinstance(run_id,str) or not run_id:raise ValueError('Missing new training run ID')
                if training_run_id and run_id!=training_run_id:raise ValueError('Training run ID mismatch')
                body['training_run_id']=run_id
            except (OSError,ValueError,KeyError,TypeError) as error:
                # The subprocess outcome remains factual even if its trace metadata is absent.
                body['metadata_error']=type(error).__name__
        self.finish(identity,code,body)
        return code

    def finish(self,identity: str,code: int,body: dict):
        kind='training.completed' if code==0 else 'training.failed'
        with self.transaction() as db:
            updated = db.execute("UPDATE training_runs SET state=?,returncode=? WHERE training_execution_id=? AND state='running'",
                                 (kind, code, identity))
            if not updated.rowcount:
                return
            self.event(db,identity,kind,{**body,'returncode':code})
