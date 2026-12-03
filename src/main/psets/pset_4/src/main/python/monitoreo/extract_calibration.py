"""Reproducible extraction of the historical PSI calibration candidate inputs."""
import json,hashlib
from pathlib import Path
from simulacion.queries import feature_query
from kestra_ingestion.connection import connect
import argparse


def main():
    parser=argparse.ArgumentParser(description="Extract label-free historical PSI control windows, excluding July embargo")
    parser.add_argument('--simulation-dir',type=Path,required=True)
    args=parser.parse_args()
    root=args.simulation_dir
    for name in ('psi_controls.parquet','psi_controls_source.json'):
     if (root/name).exists():raise FileExistsError(f'Refusing to overwrite {name}')
    m=json.loads((root/'manifest.json').read_text());contract=m['config']['contract']
    ref=json.loads((root/'monitoring_reference.json').read_text())
    base=feature_query(m['config']['source'],contract['columns'],128).replace("'2019-11-01'::DATE AND '2019-11-30'::DATE","'2018-01-01'::DATE AND '2019-09-30'::DATE")
    base+=" ORDER BY SHA2(SSD_KEY || TO_VARCHAR(OBSERVATION_DATE),256) LIMIT 2048"
    assert hashlib.sha256(base.encode()).hexdigest()==ref['query_sha256']
    source=feature_query(m['config']['source'],contract['columns'],512).replace("'2019-11-01'::DATE AND '2019-11-30'::DATE","'2019-01-01'::DATE AND '2019-09-30'::DATE")
    query=f'''SELECT *,FLOOR(DATEDIFF('day','2019-01-01'::DATE,OBSERVATION_DATE)/4)::INTEGER AS CONTROL_WINDOW FROM ({source})
    WHERE MONTH(OBSERVATION_DATE)<>7
    QUALIFY ROW_NUMBER() OVER(PARTITION BY CONTROL_WINDOW ORDER BY SHA2(SSD_KEY || TO_VARCHAR(OBSERVATION_DATE),256))<=512'''
    with connect() as conn:
     with conn.cursor() as c:
      c.execute(base);rows=c.fetchall();names=[x[0] for x in c.description];qid=c.sfqid
      data=[dict(zip(names,r)) for r in rows]
      assert [float(r['DAYS_SINCE_FIRST_SEEN']) for r in data]==ref['features']['DAYS_SINCE_FIRST_SEEN']['values']
      metadata={'reference_query_id':qid,'reference_query_sha256':ref['query_sha256'],
       'reference_observation_dates':[str(r['OBSERVATION_DATE']) for r in data]}
      c.execute(query);frame=c.fetch_pandas_all();metadata['controls_query_id']=c.sfqid
      metadata['controls_query_sha256']=hashlib.sha256(query.encode()).hexdigest()
    frame.to_parquet(root/'psi_controls.parquet',index=False)
    (root/'psi_controls_source.json').write_text(json.dumps(metadata))
    print('EXTRACTED',len(frame),'rows',frame.CONTROL_WINDOW.nunique(),'windows','reference_dates',len(data))


if __name__=='__main__':main()
