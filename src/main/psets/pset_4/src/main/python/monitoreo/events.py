"""Read durable lifecycle events without creating files or changing producer state."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from prometheus_client.core import GaugeMetricFamily

ALERT_TRANSITIONS={'detected','updated','resolved','reopened'}
LABELS=('event_id','kind','simulation','scenario','batch','alert_id','model_version','run_id',
        'execution_id','flow_id','task_id','training_execution_id','training_run_id',
        'logical_at','metric','feature','severity')


def read_events(directory: Path) -> list[dict]:
    path=directory/'monitoring.sqlite3'
    if not path.exists():return []
    # mode=ro avoids migrations, reservations and accidental creation on a scrape.
    with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True,timeout=10)) as db:
        db.row_factory=sqlite3.Row
        db.execute('BEGIN')
        tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        result=[]
        if 'events' in tables:
            for row in db.execute('SELECT * FROM events ORDER BY rowid'):
                if row['kind'] not in ALERT_TRANSITIONS:continue
                body=json.loads(row['payload']);scope=body['scope'];mdc=body.get('mdc',{})
                alert=body['alert']
                result.append({'event_id':row['event_id'],'kind':'alert.'+row['kind'],
                  'occurred_at':row['occurred_at'],'logical_at':row['logical_at'],
                  **scope,'alert_id':row['alert_id'],**{k:mdc.get(k,'') for k in ('execution_id','flow_id','task_id')},
                  **{k:alert.get(k,'') for k in ('metric','feature','severity')}})
        if 'training_events' in tables:
            for row in db.execute('SELECT * FROM training_events ORDER BY rowid'):
                result.append({**json.loads(row['payload']),'event_id':row['event_id'],
                               'kind':row['kind'],'occurred_at':row['occurred_at']})
        return result


def event_metrics(directory: Path, simulation_id: str):
    metric=GaugeMetricFamily('pset4_event_timestamp_seconds',
      'Immutable UTC occurrence time; one series per durable lifecycle event',labels=LABELS)
    for event in read_events(directory):
        if event.get('simulation_id')!=simulation_id:continue
        values={**event,'simulation':event['simulation_id'],'batch':event.get('batch_id','')}
        metric.add_metric([str(values.get(k,'') if values.get(k) is not None else '') for k in LABELS],event['occurred_at'])
    yield metric
