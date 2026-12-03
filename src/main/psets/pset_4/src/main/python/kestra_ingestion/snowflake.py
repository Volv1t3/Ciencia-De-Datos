"""Persist input-deduplicated results and the complete classification event trail."""
from kestra_ingestion.connection import connect, operations_namespace
from operational.json import canonical_json


class SnowflakeWriter:
    def write(self, record):
        return self.write_many([record])

    def write_many(self, records):
        if not records:
            return
        namespace = operations_namespace()
        # A MERGE source must itself be deduplicated: standard Snowflake tables do not
        # enforce uniqueness when several unmatched source rows share the same key.
        inputs = list({r['idempotency_key']:r for r in reversed(records)}.values())
        events = list({r['output']['id_prediccion']:r for r in reversed(records)}.values())
        input_payload = (canonical_json(inputs),)
        event_payload = (canonical_json([{k:v for k,v in event.items() if k != "inputs"}
                                         for event in events]),)
        with connect() as connection:
            with connection.cursor() as cursor:
                # Commit both records together. Replays are safe even after a lost commit response.
                cursor.execute("BEGIN")
                try:
                    cursor.execute(f"""MERGE INTO {namespace}.PREDICCIONES t
                        USING (SELECT value r FROM TABLE(FLATTEN(INPUT=>PARSE_JSON(%s)))) s
                        ON t.IDEMPOTENCY_KEY = s.r:idempotency_key::string
                        WHEN NOT MATCHED THEN INSERT
                        (IDEMPOTENCY_KEY, ID_PREDICCION, TIMESTAMP_UTC, ENTRADAS, SALIDA,
                         VERSION_MODELO, RUN_ID, LATENCIA_MS, FALLBACK)
                        VALUES (s.r:idempotency_key::string, s.r:output:id_prediccion::string,
                        s.r:timestamp::timestamp_tz, s.r:inputs, s.r:output,
                        s.r:output:version_modelo::string, s.r:output:run_id::string,
                        s.r:latency_ms::float, s.r:output:fallback::boolean)""", input_payload)
                    cursor.execute(f"""MERGE INTO {namespace}.CLASIFICACIONES t
                        USING (SELECT value r FROM TABLE(FLATTEN(INPUT=>PARSE_JSON(%s)))) s
                        ON t.ID_PREDICCION = s.r:output:id_prediccion::string
                        WHEN NOT MATCHED THEN INSERT
                        (ID_PREDICCION, INPUT_SHA256, TIMESTAMP_UTC, PROBABILIDAD, UMBRAL,
                         DECISION, ACCION, NOMBRE_MODELO, ALIAS_MODELO, VERSION_MODELO,
                         RUN_ID, DATASET_SHA256, FALLBACK, LATENCIA_MS, SALIDA,
                         SIMULATION_ID, BATCH_ID, SCENARIO, SSD_KEY, OBSERVATION_DATE, SIMULATED_AT)
                        VALUES (s.r:output:id_prediccion::string, s.r:idempotency_key::string,
                        s.r:timestamp::timestamp_tz, s.r:output:probabilidad::float,
                        s.r:output:umbral::float, s.r:output:decision::boolean,
                        s.r:output:accion::string, s.r:model:nombre::string,
                        s.r:model:alias::string, s.r:output:version_modelo::string,
                        s.r:output:run_id::string, s.r:model:dataset_sha256::string,
                        s.r:output:fallback::boolean, s.r:latency_ms::float, s.r:output,
                        s.r:simulation:simulation_id::string, s.r:simulation:batch_id::integer,
                        s.r:simulation:scenario::string, s.r:simulation:ssd_key::string,
                        s.r:simulation:observation_date::date, s.r:simulation:simulated_at::date)""", event_payload)
                    connection.commit()
                except Exception:
                    connection.rollback()
                    raise
