# Runtime de ingesta propiedad de Kestra

Este paquete es independiente del API y de los modelos de inferencia. La imagen Dockerfile.pset4.ingestion instala solo el conector Snowflake y el código de ingesta/logging.

Flow: predicciones_replay, namespace ssd_failure_prediction.pset4, cada 5 minutos, concurrencia 1.

1. ensure_tables: `python -m kestra_ingestion.cli provision`; CREATE IF NOT EXISTS de base/esquema/tablas y vista de auditoría.
2. ingest_transactions: `python -m kestra_ingestion.cli ingest`; lock compartido, lectura pending, SHA-256 canónico de inputs, MERGE transaccional de PREDICCIONES por hash y CLASIFICACIONES por UUID, archivo acknowledged en processed/YYYY-MM-DD.

No hay daemon de subida: el contenedor espera y Kestra invoca estos comandos. El flow no ejecuta código dentro del API. Las variables Snowflake existentes se inyectan exclusivamente al runtime consumidor (además de los servicios de datos preexistentes), nunca al API.

Un error SQL/commit/red conserva pending para retry. Un commit ambiguo se resuelve con las mismas claves. Los JSONL archivados incluyen idempotency_key e ingestion con el contexto de ejecución. Registros inválidos fallan explícitamente y permanecen pendientes. Todos los escritores de este registro deben compartir el mismo bind mount/lock; tablas estándar de Snowflake no imponen PK única automáticamente.

Logs: src/res/logs/kestra/kestra.jsonl con MDC execution_id/flow_id/task_id y request_id/trace_id/prediction_id/model_version/run_id al procesar cada transacción. El servidor Kestra escribe server.jsonl con su MDC Java mediante Logback.

El input ingestion_container del flow debe coincidir con el nombre real si cambia el proyecto Compose. El rol necesita DDL para el paso ensure_tables e INSERT/SELECT para ingesta. No se ejecutan comandos de ingesta desde el API.
