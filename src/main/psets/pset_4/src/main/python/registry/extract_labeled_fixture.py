"""Extract complete test-window SSD histories and evaluate the frozen champion offline.

Run from pset_4 with API dependencies installed:
PYTHONPATH=src/main/python python src/main/python/registry/extract_labeled_fixture.py
Connection uses the same environment/PAT convention as snowflake_io.py.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import subprocess
import sys

import pandas as pd
import snowflake.connector

ROOT = Path(__file__).resolve().parents[4]
TABLE = 'S_CDATOS_PSET2.S_CDATOS_PSET2_OBT.OBT_MC1_RN'


def build_query(columns: list[str]) -> str:
    # Age must be computed before restricting dates, exactly as PSet 3 datos.sql_extraccion.
    selected = ',\n'.join(f'"{c}"::FLOAT AS "{c}"' for c in columns)
    return f"""
WITH eligible_disks AS (
    SELECT SSD_KEY,
           MAX(IFF(DAYS_TO_FAILURE BETWEEN 7 AND 30, 1, 0)) AS HAS_EVENT
    FROM {TABLE}
    WHERE OBSERVATION_DATE BETWEEN '2019-11-01'::DATE AND '2019-11-30'::DATE
      AND TARGET_30D IS NOT NULL
    GROUP BY SSD_KEY
), selected_disks AS (
    SELECT SSD_KEY FROM eligible_disks
    QUALIFY ROW_NUMBER() OVER (PARTITION BY HAS_EVENT ORDER BY SHA2(SSD_KEY, 256), SSD_KEY) <= 16
), aged AS (
    SELECT o.*,
           DATEDIFF('day', MIN(OBSERVATION_DATE) OVER (
               PARTITION BY o.SSD_KEY ORDER BY OBSERVATION_DATE
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), OBSERVATION_DATE)
               AS DAYS_SINCE_FIRST_SEEN
    FROM {TABLE} o JOIN selected_disks d ON o.SSD_KEY = d.SSD_KEY
)
SELECT SSD_KEY, OBSERVATION_DATE, DAYS_TO_FAILURE::FLOAT AS DAYS_TO_FAILURE,
       TARGET_30D::FLOAT AS TARGET_30D, {selected}
FROM aged
WHERE OBSERVATION_DATE BETWEEN '2019-11-01'::DATE AND '2019-11-30'::DATE
  AND TARGET_30D IS NOT NULL
ORDER BY SSD_KEY, OBSERVATION_DATE
""".strip()


def main() -> None:
    import mlflow.sklearn
    fixture_dir = ROOT / 'tests/fixtures'
    # Match the frozen offline artifact rather than a mutable champion alias.
    model = mlflow.sklearn.load_model(str(fixture_dir / 'champion'))
    columns = list(model.feature_names_in_)
    config = json.loads(subprocess.check_output([
        'docker', 'compose', '--project-directory', str(ROOT), '--env-file',
        str(ROOT / 'src/res/env/.env'), 'config', '--format', 'json'
    ]))['services']['spark']['environment']
    options = dict(account=config['SNOWFLAKE_ACCOUNT'], user=config['SNOWFLAKE_USER'],
                   password=config.get('SNOWFLAKE_EDA_PAT') or config.get('SNOWFLAKE_PASSWORD'),
                   role=config.get('SNOWFLAKE_ROLE'), warehouse=config['SNOWFLAKE_WAREHOUSE'],
                   login_timeout=15, network_timeout=30,
                   session_parameters={'QUERY_TAG': 'pset4-fixed-labeled-fixture',
                                       'STATEMENT_TIMEOUT_IN_SECONDS': 180})
    sql = build_query(columns)
    with snowflake.connector.connect(**options) as connection:
        with connection.cursor() as cursor:
            cursor.execute(sql)
            query_id = cursor.sfqid
            frame = pd.DataFrame(cursor.fetchall(), columns=[c[0] for c in cursor.description])
    if frame.empty or frame.duplicated(['SSD_KEY', 'OBSERVATION_DATE']).any():
        raise ValueError('Empty fixture or duplicate SSD-day grain')
    if set(frame.TARGET_30D.unique()) != {0., 1.}:
        raise ValueError('Fixture must include both target classes')
    frame['OBSERVATION_DATE'] = pd.to_datetime(frame['OBSERVATION_DATE'])
    frame[columns] = frame[columns].astype('float32')  # PSet 3 dataset contract.
    # Persist and evaluate the same materialized representation used by the offline test.
    path = fixture_dir / 'labeled_histories.parquet'
    frame.to_parquet(path, index=False, compression='zstd')
    frame = pd.read_parquet(path)
    sys.path.insert(0, str(ROOT / 'src/main/python/training'))
    from src import pipeline as pl
    scores = model.predict_proba(frame[columns])[:, 1]
    metric = pl.curva_evento(frame.SSD_KEY, frame.OBSERVATION_DATE, frame.DAYS_TO_FAILURE, scores)
    reference = {
        'source_table': TABLE, 'snowflake_query_id': query_id,
        'sql_sha256': hashlib.sha256(sql.encode()).hexdigest(),
        'dataset_sha256': hashlib.sha256(path.read_bytes()).hexdigest(),
        'source_run_id': 'ee39486d8f394a31898a059488f704eb', 'model_version': '5',
        'metric': 'pr_auc_evento', 'value': metric.pr_auc, 'atol': 1e-6, 'rtol': 1e-6,
        'rows': len(frame), 'ssd_count': frame.SSD_KEY.nunique(), 'events': metric.eventos,
        'window': ['2019-11-01', '2019-11-30'],
        'selection': '16 disks per HAS_EVENT stratum ordered by SHA256(SSD_KEY); all labeled November rows',
        'scope': 'Regression fixture, enriched by event stratum; not population performance or the full test metric',
        'metric_implementation': 'PSet3 pipeline.curva_evento, 400 thresholds, 30-day episodes, success 7-30 days',
    }
    (fixture_dir / 'labeled_reference.json').write_text(json.dumps(reference, indent=2) + '\n')
    (fixture_dir / 'labeled_extraction.sql').write_text(sql + '\n')
    print(json.dumps(reference, indent=2))


if __name__ == '__main__':
    main()
