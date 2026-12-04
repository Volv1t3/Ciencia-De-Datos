"""Durable alert identities, lifecycle history and at-most-once notification claims.

Mutable measurements, policy thresholds and execution IDs never enter the alert ID.
A new batch/model is a new evaluation scope. Reopening the same ID never renotifies.
"""
from contextlib import contextmanager
from datetime import datetime,timezone
import hashlib
import json
import re
import sqlite3
from operational.json import canonical_json
from operational.filesystem import sync_directory

FIELDS=('metric','feature','value','threshold','window','severity','receiver','action','level','raw_train_psi','warning_threshold','alert_threshold',
        'threshold_source','feature_group','retraining_candidate','alert_type')


def alert_id(scope: dict, alert: dict) -> str:
    identity={**scope,'metric':alert['metric'],'feature':alert.get('feature','')}
    return hashlib.sha256(canonical_json(identity).encode()).hexdigest()


def payload(alert: dict) -> dict:
    return {key:alert[key] for key in FIELDS if key in alert}


def iso(value):
    return datetime.fromtimestamp(value,timezone.utc).isoformat() if value is not None else None


class AlertLedger:
    def __init__(self,store,clock=None):
        self.store=store;self.path=store.directory/'monitoring.sqlite3'
        self.clock=clock or (lambda:datetime.now(timezone.utc))
        with self.connection() as db:
            db.executescript('''CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY,value TEXT);
              CREATE TABLE IF NOT EXISTS alerts (
               alert_id TEXT PRIMARY KEY,scope_id TEXT NOT NULL,scope TEXT NOT NULL,payload TEXT NOT NULL,
               status TEXT NOT NULL,first_seen REAL,last_seen REAL NOT NULL,resolved_at REAL,
               claimed_at REAL,claim_mdc TEXT,legacy INTEGER NOT NULL DEFAULT 0,revision INTEGER NOT NULL);
              CREATE INDEX IF NOT EXISTS alert_scope ON alerts(scope_id);
              CREATE TABLE IF NOT EXISTS events (
               event_id TEXT PRIMARY KEY,alert_id TEXT NOT NULL,kind TEXT NOT NULL,occurred_at REAL NOT NULL,
               logical_at TEXT,payload TEXT NOT NULL);''')
        sync_directory(store.directory,'kestra')
        self._import_legacy()

    @contextmanager
    def connection(self):
        db=sqlite3.connect(self.path,timeout=30,isolation_level=None)
        db.row_factory=sqlite3.Row
        db.execute('PRAGMA synchronous=FULL')
        try:yield db
        finally:db.close()

    @contextmanager
    def transaction(self):
        with self.connection() as db:
            db.execute('BEGIN IMMEDIATE')
            try:yield db;db.commit()
            except BaseException:db.rollback();raise

    def now(self):
        value=self.clock()
        if value.tzinfo is None:raise ValueError('Lifecycle clock must be timezone-aware')
        return value.timestamp()

    def _event(self,db,identity,revision,kind,now,logical_at,body):
        event=hashlib.sha256(canonical_json([identity,revision,kind]).encode()).hexdigest()
        db.execute('INSERT INTO events VALUES (?,?,?,?,?,?)',
                   (event,identity,kind,now,logical_at,canonical_json(body)))

    def _import_legacy(self):
        # Conservative migration: a previously persisted report may already have
        # emitted its notifications. Never replay those warnings after installation.
        with self.transaction() as db:
            if db.execute("SELECT 1 FROM metadata WHERE key='legacy_imported'").fetchone():return
            manifest=self.store.read('manifest.json');contract=manifest['config']['contract']
            now=self.now()
            for path in sorted(self.store.directory.glob('monitoring_*.json')):
                match=re.fullmatch(r'monitoring_(clean|drift)_([1-8])',path.stem)
                if match is None:continue
                report=json.loads(path.read_text())
                scope={'simulation_id':manifest['simulation_id'],'scenario':match[1],
                  'batch_id':int(match[2]),'model_version':contract['version'],'run_id':contract['run_id']}
                if report.get('context'):
                    scope={key:report['context'][key] for key in scope}
                scope_id=hashlib.sha256(canonical_json(scope).encode()).hexdigest()
                # New snapshots retain resolved tombstones too, allowing conservative restore.
                previous=report.get('alert_lifecycle',report.get('alerts',[]))
                for alert in previous:
                    identity=alert_id(scope,alert);body=payload(alert)
                    status=alert.get('status','active')
                    first=alert.get('first_seen_at')
                    first=datetime.fromisoformat(first).timestamp() if first else None
                    resolved=alert.get('resolved_at');resolved=datetime.fromisoformat(resolved).timestamp() if resolved else None
                    inserted=db.execute('INSERT OR IGNORE INTO alerts VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
                      (identity,scope_id,canonical_json(scope),canonical_json(body),status,first,now,resolved,now,'{}',1,0)).rowcount
                    if inserted:self._event(db,identity,0,'legacy_import',now,None,{'scope':scope,'alert':body,'notification_assumed_claimed':True,'first_seen_known':first is not None})
            db.execute("INSERT INTO metadata VALUES ('legacy_imported','true')")

    def observe(self,scope: dict, candidates: list[dict], logical_at: str, mdc: dict) -> list[dict]:
        scope_id=hashlib.sha256(canonical_json(scope).encode()).hexdigest();now=self.now()
        active={alert_id(scope,a):payload(a) for a in candidates}
        with self.transaction() as db:
            for identity,body in active.items():
                row=db.execute('SELECT * FROM alerts WHERE alert_id=?',(identity,)).fetchone()
                if row is None:
                    db.execute('INSERT INTO alerts VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
                      (identity,scope_id,canonical_json(scope),canonical_json(body),'active',now,now,None,None,None,0,1))
                    self._event(db,identity,1,'detected',now,logical_at,{'scope':scope,'alert':body,'mdc':mdc})
                else:
                    changed=row['payload']!=canonical_json(body) or row['status']!='active'
                    revision=row['revision']+int(changed)
                    db.execute("UPDATE alerts SET payload=?,status='active',last_seen=?,resolved_at=NULL,revision=? WHERE alert_id=?",
                      (canonical_json(body),now,revision,identity))
                    if changed:self._event(db,identity,revision,'reopened' if row['status']=='resolved' else 'updated',now,logical_at,{'scope':scope,'alert':body,'mdc':mdc})
            for row in db.execute("SELECT * FROM alerts WHERE scope_id=? AND status='active'",(scope_id,)).fetchall():
                if row['alert_id'] not in active:
                    revision=row['revision']+1
                    db.execute("UPDATE alerts SET status='resolved',resolved_at=?,last_seen=?,revision=? WHERE alert_id=?",(now,now,revision,row['alert_id']))
                    self._event(db,row['alert_id'],revision,'resolved',now,logical_at,{'scope':scope,'alert':json.loads(row['payload']),'mdc':mdc})
        return self.states(scope)

    def states(self,scope: dict) -> list[dict]:
        scope_id=hashlib.sha256(canonical_json(scope).encode()).hexdigest()
        with self.connection() as db:
            return [self.entry(row) for row in db.execute('SELECT * FROM alerts WHERE scope_id=? ORDER BY alert_id',(scope_id,))]

    @staticmethod
    def entry(row):
        return {**json.loads(row['payload']),'alert_id':row['alert_id'],'status':row['status'],
          'first_seen_at':iso(row['first_seen']),'last_seen_at':iso(row['last_seen']),
          'resolved_at':iso(row['resolved_at']),'notification_claimed_at':iso(row['claimed_at']),
          'legacy_notification_assumed':bool(row['legacy']),'notification_policy':'never_renotify'}

    def claim(self,identity: str, logical_at: str, mdc: dict):
        now=self.now()
        with self.transaction() as db:
            row=db.execute('SELECT * FROM alerts WHERE alert_id=?',(identity,)).fetchone()
            if row is None or row['status']!='active' or row['claimed_at'] is not None:return None
            db.execute('UPDATE alerts SET claimed_at=?,claim_mdc=? WHERE alert_id=?',(now,canonical_json(mdc),identity))
            self._event(db,identity,row['revision'],'notification_claimed',now,logical_at,
              {'scope':json.loads(row['scope']),'alert':json.loads(row['payload']),'mdc':mdc})
            return self.entry(db.execute('SELECT * FROM alerts WHERE alert_id=?',(identity,)).fetchone())

    def events(self) -> list[dict]:
        with self.connection() as db:
            return [{**dict(row),'payload':json.loads(row['payload'])} for row in db.execute('SELECT * FROM events ORDER BY rowid')]
