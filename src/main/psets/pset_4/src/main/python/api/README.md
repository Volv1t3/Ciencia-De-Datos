# API de inferencia

El API valida las 419 features, ejecuta el pipeline ajustado, aplica tau_operacion y publica un documento JSONL durable antes de devolver 200. No importa Snowflake, no recibe sus credenciales, no crea tablas y no ingiere/deduplica registros.

## Módulos

- models/: firma MLflow dinámica, restricciones OBT y respuesta Pydantic.
- services/: carga por alias/versión inmutable, inferencia y fallback PSet 3.
- endpoints/: /salud, /modelo y /predecir.
- metrics/: instrumentación Prometheus.
- middleware/correlation.py: contexto request_id/trace_id y X-Request-ID.
- audit/records.py y transaction_log.py: envelope de transacción y publicación local; sin consumidor ni uploader.

Las medidas SMART/medias/shifts pueden contener null manteniendo todas las claves requeridas. Conteos y banderas respetan el contrato OBT. El pipeline registrado transforma una sola vez; no se vuelve a ajustar ni se aplica preprocessing dos veces. /modelo refleja el modelo realmente usado, incluido respaldo.

## Archivos durables

Compose monta src/res/operational/transactions en /workspace/transactions y src/res/logs/api en /var/log/pset4/api. El API escribe pending/<UUID>.jsonl por publicación atómica, tras flush/fsync de datos; los temporales nunca se consideran consumibles. API_UID/API_GID deben corresponder a id -u/id -g del dueño de los bind mounts.

Los logs api.jsonl contienen timestamp UTC, servicio, nivel, evento y MDC de solicitud/predicción/modelo/run; no incluyen entradas ni credenciales. Rotación UTC diaria, 30 históricos. Los inputs completos viven en el diario transaccional. Ver docs/evidencia/separacion_api_kestra.md para el límite de sincronización de directorios de Docker Desktop.

## Ingesta

Kestra ejecuta src/main/kestra/flows/predicciones_replay.yml: ensure_tables -> ingest_transactions. Usa el servicio independiente transactions-ingestion, que contiene kestra_ingestion y operational, sin importar API. El consumidor calcula SHA-256 y archiva los registros confirmados; el API jamás ejecuta esa operación.

Las URLs MLflow en Docker Desktop usan host.docker.internal:5050; localhost:5050 corresponde al host. FORCE_FALLBACK requiere artefacto baseline real y responde fallback=true. Los tests offline están en tests/ y no requieren Snowflake/MLflow remotos.
