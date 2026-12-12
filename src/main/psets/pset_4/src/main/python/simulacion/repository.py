"""Snowflake feature snapshot, batch ledger and delayed truth join; used only by Kestra."""
import json
from kestra_ingestion.connection import connect, operations_namespace
from operational.json import canonical_json
from simulacion.queries import identifier, feature_query


class Repository:
    def __init__(self, source):
        self.source=identifier(source,3)
        self.namespace=operations_namespace()

    def freeze_features(self, simulation_id, columns, disk_limit):
        sql=feature_query(self.source,columns,disk_limit)
        with connect() as connection:
            with connection.cursor() as c:
                c.execute(f"""MERGE INTO {self.namespace}.SIMULACION_FEATURES t
                 USING (SELECT %s AS SIMULATION_ID, f.SSD_KEY, f.OBSERVATION_DATE,
                  OBJECT_DELETE(OBJECT_CONSTRUCT_KEEP_NULL(f.*),'SSD_KEY','OBSERVATION_DATE') AS INPUTS
                  FROM ({sql}) f) s
                 ON t.SIMULATION_ID=s.SIMULATION_ID AND t.SSD_KEY=s.SSD_KEY
                  AND t.OBSERVATION_DATE=s.OBSERVATION_DATE
                 WHEN NOT MATCHED THEN INSERT (SIMULATION_ID,SSD_KEY,OBSERVATION_DATE,INPUTS)
                 VALUES (s.SIMULATION_ID,s.SSD_KEY,s.OBSERVATION_DATE,s.INPUTS)""",(simulation_id,))
                c.execute(f"SELECT OBSERVATION_DATE,COUNT(*) FROM {self.namespace}.SIMULACION_FEATURES WHERE SIMULATION_ID=%s GROUP BY 1",(simulation_id,))
                return {row[0].isoformat():row[1] for row in c.fetchall()}

    def save_lots(self, manifest):
        values=[{**batch,'scenario':scenario,'simulation_id':manifest['simulation_id'],
                 'config':manifest['config']} for batch in manifest['batches'] for scenario in ('clean','drift')]
        with connect() as connection:
            with connection.cursor() as c:
                c.execute(f"""MERGE INTO {self.namespace}.SIMULACION_LOTES t
                USING (SELECT value r FROM TABLE(FLATTEN(INPUT=>PARSE_JSON(%s)))) s
                ON t.SIMULATION_ID=s.r:simulation_id::string AND t.SCENARIO=s.r:scenario::string
                  AND t.BATCH_ID=s.r:batch_id::integer
                WHEN NOT MATCHED THEN INSERT
                  (SIMULATION_ID,SCENARIO,BATCH_ID,START_DATE,END_DATE,TARGET_AVAILABLE_AT,STATUS,EXPECTED_ROWS,CONFIG)
                VALUES (s.r:simulation_id::string,s.r:scenario::string,s.r:batch_id::integer,
                  s.r:start::date,s.r:end::date,s.r:available_on::date,'planned',s.r:expected_rows::integer,s.r:config)""",(canonical_json(values),))

    def feature_rows(self, simulation_id, batch):
        with connect() as connection:
            with connection.cursor() as c:
                c.execute(f"""SELECT SSD_KEY,OBSERVATION_DATE,INPUTS FROM {self.namespace}.SIMULACION_FEATURES
                WHERE SIMULATION_ID=%s AND OBSERVATION_DATE BETWEEN %s AND %s ORDER BY OBSERVATION_DATE,SSD_KEY""",
                (simulation_id,batch['start'],batch['end']))
                while True:
                    rows=c.fetchmany(128)
                    if not rows:break
                    for key,day,inputs in rows:
                        yield key,day.isoformat(),json.loads(inputs) if isinstance(inputs,str) else inputs

    def scored_ids(self, simulation_id, batch_id):
        with connect() as connection:
            with connection.cursor() as c:
                c.execute(f"""SELECT SCENARIO,SSD_KEY,OBSERVATION_DATE,ID_PREDICCION,VERSION_MODELO,RUN_ID
                FROM {self.namespace}.CLASIFICACIONES WHERE SIMULATION_ID=%s AND BATCH_ID=%s
                QUALIFY ROW_NUMBER() OVER (PARTITION BY SCENARIO,SSD_KEY,OBSERVATION_DATE ORDER BY TIMESTAMP_UTC,ID_PREDICCION)=1""",(simulation_id,batch_id))
                return {(r[0],r[1],r[2].isoformat()):{'id_prediccion':r[3],'version_modelo':r[4],'run_id':r[5]} for r in c.fetchall()}

    def mark_scored(self, simulation_id, batch_id):
        with connect() as connection:
            with connection.cursor() as c:
                c.execute(f"UPDATE {self.namespace}.SIMULACION_LOTES SET STATUS='awaiting_labels' WHERE SIMULATION_ID=%s AND BATCH_ID=%s AND STATUS='planned'",(simulation_id,batch_id))

    def labeled_prefix(self, manifest, batch, scenario, as_of, *, audit_features=False):
        from datetime import date
        if as_of < date.fromisoformat(batch['available_on']):
            raise ValueError('Target horizon has not elapsed')
        import pandas as pd

        feature_columns = feature_join = ''
        if audit_features:
            feature_columns = """, TRY_TO_DOUBLE(f.INPUTS:DAYS_SINCE_FIRST_SEEN::VARCHAR) AS AGE_ORIGINAL,
                TRY_TO_DOUBLE(f.INPUTS:R_198::VARCHAR) AS R_198,
                COALESCE(ARRAY_CONTAINS('R_198'::VARIANT, OBJECT_KEYS(f.INPUTS)), FALSE) AS R_198_PRESENT"""
            feature_join = f"""LEFT JOIN {self.namespace}.SIMULACION_FEATURES f
                ON f.SIMULATION_ID=p.SIMULATION_ID AND p.SSD_KEY=f.SSD_KEY
                AND p.OBSERVATION_DATE=f.OBSERVATION_DATE"""
        with connect() as connection:
            with connection.cursor() as c:
                c.execute(f"""WITH predictions AS (
                 SELECT * FROM {self.namespace}.CLASIFICACIONES
                 WHERE SIMULATION_ID=%s AND SCENARIO=%s AND BATCH_ID<=%s
                 QUALIFY ROW_NUMBER() OVER (PARTITION BY SSD_KEY,OBSERVATION_DATE ORDER BY TIMESTAMP_UTC,ID_PREDICCION)=1
                ) SELECT p.SSD_KEY,p.OBSERVATION_DATE,p.BATCH_ID,p.PROBABILIDAD,
                  p.VERSION_MODELO,p.RUN_ID,p.UMBRAL,o.TARGET_30D::FLOAT TARGET_30D,
                  o.DAYS_TO_FAILURE::FLOAT DAYS_TO_FAILURE {feature_columns}
                 FROM predictions p JOIN {self.source} o
                   ON o.SSD_KEY=p.SSD_KEY AND o.OBSERVATION_DATE=p.OBSERVATION_DATE
                 {feature_join}
                 ORDER BY p.OBSERVATION_DATE,p.SSD_KEY""",(manifest['simulation_id'],scenario,batch['batch_id']))
                return pd.DataFrame(c.fetchall(),columns=[x[0] for x in c.description])

    def save_evaluation(self, manifest, batch, scenario, as_of, metrics):
        contract=manifest['config']['contract']
        with connect() as connection:
            with connection.cursor() as c:
                c.execute(f"""MERGE INTO {self.namespace}.SIMULACION_EVALUACIONES t
                USING (SELECT %s SIMULATION_ID,%s SCENARIO,%s BATCH_ID,%s AS_OF,%s MODEL_VERSION,%s RUN_ID,PARSE_JSON(%s) METRICS) s
                ON t.SIMULATION_ID=s.SIMULATION_ID AND t.SCENARIO=s.SCENARIO AND t.BATCH_ID=s.BATCH_ID
                WHEN NOT MATCHED THEN INSERT (SIMULATION_ID,SCENARIO,BATCH_ID,AS_OF,MODEL_VERSION,RUN_ID,METRICS)
                VALUES (s.SIMULATION_ID,s.SCENARIO,s.BATCH_ID,s.AS_OF::DATE,s.MODEL_VERSION,s.RUN_ID,s.METRICS)""",
                (manifest['simulation_id'],scenario,batch['batch_id'],as_of.isoformat(),contract['version'],contract['run_id'],canonical_json(metrics)))
                c.execute(f"UPDATE {self.namespace}.SIMULACION_LOTES SET STATUS='evaluated' WHERE SIMULATION_ID=%s AND SCENARIO=%s AND BATCH_ID=%s",(manifest['simulation_id'],scenario,batch['batch_id']))
