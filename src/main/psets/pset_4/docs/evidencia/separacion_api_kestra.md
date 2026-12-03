# Separación de responsabilidades: transacciones API e ingesta Kestra

Esta arquitectura reemplaza el uploader Snowflake anteriormente implementado dentro del API.

## API

El API ejecuta inferencia y publica un JSONL por UUID en `src/res/operational/transactions/pending`. El documento contiene inputs normalizados, output completo, UTC timestamp, latencia, metadatos del modelo y MDC. No calcula la clave de deduplicación, no crea tablas y no ejecuta subidas SQL. La imagen no contiene snowflake-connector-python ni kestra_ingestion; el entorno del API no contiene variables SNOWFLAKE_.

Se hace flush/fsync del archivo antes de publicación atómica. Si falla el dato en disco se devuelve 503. La escritura se confirma antes de 200, independientemente de Snowflake. Un fallo de respuesta después de publicar puede dejar un evento durable aunque el cliente reciba error; esto es entrega al menos una vez, no una transacción distribuida HTTP/almacenamiento.

## Kestra

Flow `ssd_failure_prediction.pset4/predicciones_replay`, con Schedule cada 5 minutos y concurrencia 1:

1. `ensure_tables`: invoca `kestra_ingestion.cli provision` en el runtime dedicado transactions-ingestion. Aplica CREATE IF NOT EXISTS de base/esquema/tablas antes de consumir; los DDL no viven en la imagen API.
2. `ingest_transactions`: invoca `kestra_ingestion.cli ingest` en ese mismo runtime. Bajo lock del directorio compartido, valida documentos, calcula SHA256 del JSON canónico de inputs y ejecuta la transacción de dos MERGE: PREDICCIONES por hash de inputs y CLASIFICACIONES por UUID. Retries exponenciales de tareas; 120 segundos de timeout por statement.
3. Después del COMMIT escribe un archivo confirmado con idempotency_key y contexto ingestion bajo `processed/YYYY-MM-DD`, fsync, y retira el pendiente. Los documentos procesados permanecen en el host. Un commit ambiguo o fallo de archivo conserva un pendiente reintentable; duplicar UUID nunca añade otra clasificación.

El consumidor no es un daemon: el contenedor permanece esperando y las tareas Kestra controlan cuándo se ejecuta. No hay docker exec dentro del API. Se usa el patrón de runtimes de cómputo separados de PSet 2, con paso DDL previo, fallos que detienen la etapa siguiente y retries idempotentes.

Las credenciales existentes se configuran por Compose solo en el runtime de ingesta y los servicios de datos preexistentes. No se materializan en el YAML del flow, transacciones ni logs. Todas las instancias que escriban estas tablas deben compartir directorio/lock; tablas estándar de Snowflake no garantizan unicidad por PK entre hosts independientes.

## Ubicaciones y logging MDC

- `src/res/operational/transactions/pending`: documentos API listos para consumir.
- `src/res/operational/transactions/processed`: documentos confirmados, incluyendo hash y contexto de ingesta.
- `src/res/logs/api/api.jsonl`: JSON con timestamp UTC, nivel/servicio/evento y MDC request_id/trace_id/prediction_id/model_version/run_id. Header X-Request-ID acotado; si no es válido, UUID nuevo. Los requests quedan aislados mediante ContextVar.
- `src/res/logs/kestra/kestra.jsonl`: JSON del runtime con execution_id/flow_id/task_id y correlación original request_id/trace_id/prediction_id. No incluye features ni credenciales.
- `src/res/logs/kestra/server.jsonl`: Logback JSON del servidor Kestra con MDC Java nativo executionId/flowId/namespace/tenantId cuando existe contexto de ejecución.

Rotación diaria de logs con 30 históricos. Los diarios transaccionales no tienen borrado automático. Se requiere backup/monitoreo de capacidad. Archivos de runtime ignorados por git y excluidos del build context Docker.

Docker Desktop: los archivos de este bind mount soportan fsync de datos, pero directorios creados por el host devuelven EBADF al hacer fsync de metadata. Se verifica que el descriptor es un directorio y se registra explícitamente `directory_fsync_unsupported_file_data_fsynced` solo para EBADF/EINVAL/ENOTSUP; un EIO real o error de fsync del archivo sigue siendo fatal. Hay persistencia a reinicios de contenedor; la sincronización de metadata frente a pérdida de energía del host depende del filesystem host. No se presenta como garantía de power-loss idéntica a un filesystem Linux nativo.

API_UID/API_GID deben coincidir con el dueño de los bind mounts (id -u/id -g). Se preservó el antiguo volumen de outbox; no había transacciones pendientes al migrar.

## Validación

25 tests offline aprobados: contrato/modelo/fallback, publisher sin imports Snowflake, claves computadas en consumidor, retries/commit ambiguo, conservación y archivo de JSONL, aislamiento/correlación MDC y tratamiento de fsync. Flow validado por el servidor Kestra sin warnings.

Imagen API desplegada: snowflake package ausente, kestra_ingestion ausente, SNOWFLAKE_ env keys vacías. Se crearon logs JSON en las tres ubicaciones y se verificó MDC del servidor en 14 eventos de la ejecución.

Prueba end-to-end real:

- Predicción: 68617e44-fc03-490d-bc9a-fd2dc2901116. El API dejó el JSONL pendiente, sin idempotency_key.
- Ejecución Kestra: 5Dod6S9iPzdkbqQQmpOaSe, estado SUCCESS. Primero ensure_tables, luego ingest_transactions.
- Documento confirmado: processed/2026-12-02/68617e44-fc03-490d-bc9a-fd2dc2901116.jsonl, con hash e ingestion.
- Una clasificación en Snowflake y correlación entre MDC de solicitud y ejecución confirmada.

Esta evidencia reemplaza los comandos anteriores `python -m api.audit.replay` y `api.audit.provision`. Para lanzar una carga, ejecutar predicciones_replay desde Kestra; no invocar un uploader en el API.

Configuración contrastada con [Kestra logging](https://kestra.io/docs/configuration/observability-and-networking) y [Docker task runner](https://kestra.io/plugins/core/v1.3.38/docker-task-runner/io.kestra.plugin.scripts.runner.docker.docker), además de las clases Logback presentes en la imagen v1.3.40.

Replay real verificado: ejecución 387xiZQqn2tYOxNXgVW3QT terminó SUCCESS al volver a poner el mismo UUID en pending; se confirmó que Snowflake sigue teniendo una sola clasificación. Se habilitó después el Schedule versionado de 5 minutos.
