# Esquema operacional

Destino: SNOWFLAKE_OPERATIONS_DATABASE=S_CDATOS_PSET4 y SNOWFLAKE_OPERATIONS_SCHEMA=S_CDATOS_OPERACIONES.

001_predicciones.sql crea el registro de primer resultado por hash. 002_clasificaciones.sql crea cada evento por UUID y la vista AUDITORIA_CLASIFICACIONES.

El paso ensure_tables de predicciones_replay.yml aplica los DDL antes de consumir transacciones. El runtime de Kestra es kestra_ingestion; el API no contiene conector, SQL ni credenciales Snowflake. Ver src/main/python/kestra_ingestion/README.md.
