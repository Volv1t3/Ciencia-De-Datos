> Arquitectura histórica: el uploader dentro del API fue reemplazado por Kestra. Consultar `separacion_api_kestra.md` para implementación, ubicaciones y operación actuales; los comandos api.audit.replay/provision de este documento ya no existen.

# Auditoría durable y pruebas de aceptación

## Destino y conexión

Destino interpretado: base S_CDATOS_PSET4, esquema S_CDATOS_OPERACIONES, tabla PREDICCIONES. Variables separadas SNOWFLAKE_OPERATIONS_DATABASE/SCHEMA; no se cambia la base de lectura PSet 2. DDL: src/res/config/snowflake/operacion/001_predicciones.sql; aplicar explícitamente con rol autorizado antes de subir registros.

El helper Spark usa JDBC y requiere JVM/PySpark. El escritor API usa snowflake-connector-python con el mismo convenio de cuenta, usuario, warehouse, rol y preferencia PAT/password, sin iniciar Spark. El endpoint no hace llamadas Snowflake en el hilo de inferencia.

Referencias: [Python connector](https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api), [MERGE](https://docs.snowflake.com/en/sql-reference/sql/merge).

## Entrega y durabilidad

1. Validar input, ejecutar pipeline completo y construir respuesta Pydantic.
2. Crear UUIDv4, timestamp UTC y latencia de validación/inferencia/preparación del registro en ms (no incluye upload ni fsync).
3. Escribir un registro por archivo JSONL, fsync y publicación atómica en volumen predictions_outbox antes de devolver 200. Si el disco falla, devolver 503.
4. Worker dedicado sube mediante MERGE por hash. Solo borra JSONL tras confirmación. Fallo de red, SQL, credenciales o commit ambiguo conserva el registro.
5. El worker intenta al arrancar, al recibir trabajo y cada 30 segundos. Replay manual: `docker compose --env-file src/res/env/.env exec api python -m api.audit.replay`.
6. Flow predicciones_replay.yml: cada 5 minutos ejecuta replay en el contenedor API por Docker socket. Importar explícitamente en Kestra y ajustar input api_container si cambia el nombre. No se importó ni ejecutó aquí.

All writers share one filesystem lock for MERGE serialization. Snowflake standard-table PK/UNIQUE constraints do not enforce uniqueness; separate hosts/independent outboxes are NOT covered. API and Kestra replay use the same volume and lock. Deployment must keep one shared outbox. JSONL has no credentials. Disk capacity/retention needs monitoring; do not remove the named volume while records are pending.

## Claves y duplicados

SHA-256 de JSON canónico UTF-8 (sort_keys, compact separators, no NaN), con los campos de entrada ya validados/normalizados a sus tipos. UUID/timestamp/output/version quedan fuera de ese hash para que un reintento no cree una clave nueva. UUIDv4 ocupa 128 bits y tiene 122 bits aleatorios (los demás codifican versión/variante).

De acuerdo con la petición, un hash existente se ignora. La tabla conserva la primera predicción con esos inputs; repetidos pueden responder con UUID distintos, pero quedan deduplicados en Snowflake, incluso si cambia versión. Para auditar cada ejecución en el futuro se necesitaría separar prediction_event_id de input_hash y/o añadir SSD/fecha/lote a la identidad de solicitud. No se cambió silenciosamente la política a incluir versión o UUID.

## Fallback real

src/res/models/fallback contiene exportación save_model del DummyClassifier(strategy=prior) de PSet 3, run bab0adc8e85941178b24ca9269306ce4. Es un baseline real ajustado, no una constante elegida a mano. Su umbral 0.5 reproduce decisión binaria argmax del dummy; no reemplaza tau_operacion del champion. La firma y el run acompañan al artefacto.

Compose configura FALLBACK_MODEL_DIR=/app/fallback y el Dockerfile incluye el modelo. Ante ausencia de champion o FORCE_FALLBACK=true se usa baseline, devuelve fallback=true y registra su versión/run. Si se fuerza respaldo y falta su artefacto, retorna 503. Si una recarga falla pero existe champion válido se conserva el bundle anterior (sin fallback, salvo interruptor). No se reentrena nada durante carga ni tests.

## Pruebas y límites

Tests offline: contrato 200/422, flags inválidas por campo, dos políticas de negocio (score en umbral alerta preventiva; score inferior operación normal), exportación real champion con probabilidades de referencia, carga fallida usa dummy real, switch fallback, canonicalización SHA, replay tras reinicio, commit ambiguo, auditoría de respuesta y disco lleno, MERGE parametrizado.

La regresión de probabilidades usa las filas del input_example registrado, atol=1e-6 absoluto para tolerar diferencias CPU/GPU float32; verifica estabilidad de inferencia, NO reproduce PR-AUC por evento. Sigue pendiente muestra fija ETIQUETADA con historiales completos, las 419 features y métrica registrada para ESA muestra. No se inventaron labels ni se comparó una muestra arbitraria contra la métrica del test completo.

Pruebas ejecutadas en Python 3.11 temporal con dependencias de serving. No se construyó/recreó el contenedor en esta etapa. Probe read-only Snowflake falló; no se creó base/esquema/tabla ni se subieron datos reales. El MERGE se verificó con connector simulado; la integración live sigue pendiente.

Actualización: `docs/evidencia/fixture_etiquetado.md` documenta la muestra etiquetada ya extraída y la PR-AUC reproducida. También corrige la interpretación anterior de required/null: keys SMART obligatorias pueden contener null en medidas raw/medias/shifts legítimamente ausentes.

## Registro live de clasificación

Ver `registro_clasificaciones.md`: las dos tablas y la vista ya están aprovisionadas, la carga live y el replay pasaron. CLASIFICACIONES conserva cada UUID aunque PREDICCIONES deduplique las entradas. Esto reemplaza las limitaciones históricas de falta de DDL y de pérdida de decisiones repetidas indicadas arriba.
