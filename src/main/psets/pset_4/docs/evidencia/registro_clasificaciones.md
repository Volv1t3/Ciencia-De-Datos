> Actualización: las tablas y garantías de auditoría se mantienen, pero la provisión e ingesta son ahora responsabilidad exclusiva de Kestra. Ver `separacion_api_kestra.md`.

# Registro decisional y trail de clasificación

## Estado anterior

El DDL solo estaba preparado; el contenedor activo ni siquiera incluía api/audit. El flujo de código nuevo guardaba JSONL durable antes de responder y subía al registro PREDICCIONES, pero no se había desplegado. Además, deduplicar solo por SHA-256 de las entradas no conserva todas las decisiones para unas mismas features.

## Esquema live

Se aprovisionaron y verificaron en Snowflake:

- S_CDATOS_PSET4.S_CDATOS_OPERACIONES.PREDICCIONES: primer resultado por hash de inputs, preservando la política solicitada de ignorar inputs ya presentes.
- S_CDATOS_PSET4.S_CDATOS_OPERACIONES.CLASIFICACIONES: una clasificación por ID_PREDICCION UUIDv4. Guarda INPUT_SHA256, timestamp UTC, probabilidad, umbral aplicado, decisión, acción, nombre/alias/versión del modelo, run, hash de snapshot, fallback, latencia y salida completa.
- S_CDATOS_PSET4.S_CDATOS_OPERACIONES.AUDITORIA_CLASIFICACIONES: vista que añade las entradas a cada clasificación mediante el hash.

SQL para revisar las últimas decisiones:

```sql
SELECT ID_PREDICCION, TIMESTAMP_UTC, PROBABILIDAD, UMBRAL, DECISION, ACCION,
       NOMBRE_MODELO, VERSION_MODELO, RUN_ID, DATASET_SHA256, FALLBACK,
       LATENCIA_MS, ENTRADAS, SALIDA
FROM S_CDATOS_PSET4.S_CDATOS_OPERACIONES.AUDITORIA_CLASIFICACIONES
ORDER BY TIMESTAMP_UTC DESC;
```

El endpoint captura identidad y dataset_sha256 del mismo snapshot que produjo la predicción. El loader obtiene el hash del parámetro datos_sha256 del run; si una exportación antigua no incluye el hash, el campo queda nulo, sin inventar linaje.

## Flujo y garantías

La respuesta solo se reconoce tras fsync del outbox. El worker hace BEGIN, MERGE de PREDICCIONES por hash, MERGE de CLASIFICACIONES por UUID y COMMIT. Un error revierte ambos MERGE y conserva el JSONL para replay. Un commit confirmado por Snowflake pero perdido en red se reintenta con las mismas claves. El lock compartido serializa API y replay Kestra.

Requests nuevos idénticos: mismo hash, UUID distinto, una entrada deduplicada y dos clasificaciones auditables. Replay del mismo evento: mismo UUID y hash, cero filas nuevas. Los UUID no se mezclan en el hash del input.

No se agregan aún MONITOREO/ALERTAS/REENTRENAMIENTOS: pertenecen a flujos posteriores y no deben presentarse como evidencia de inferencia ya implementada.

## Validación real

Se enviaron dos predicciones al endpoint FastAPI con el champion real v5, se subieron a Snowflake y se repitió su replay. IDs:

- c1415ea0-083d-4e9e-9705-cf80322c54a6
- 70d17f70-584b-4f66-bff2-64a03ff28af8

Resultado: 1 fila por hash en PREDICCIONES, 2 filas de CLASIFICACIONES, 2 filas en la vista con sus inputs, hash de dataset presente en ambas clasificaciones, sin duplicados tras replay y 0 JSONL pendientes. Estos registros de verificación permanecen en Snowflake como evidencia.

Pruebas offline: transacción parametrizada, claves separadas de input/evento y rollback si falla el segundo MERGE, además de la suite anterior.

## Contenedor desplegado

Se reconstruyó y recreó únicamente pset_4-api-1. La imagen anterior no contenía api/audit; la nueva incluye writer, fallback, volumen durable y DDL.

Una petición HTTP al puerto publicado del contenedor produjo ID f9768bea-85ef-49eb-9ca1-7794d3fda8c5 con fallback=false. Se verificó su fila en la vista de auditoría de Snowflake: probabilidad idéntica a la respuesta, latencia 9.435583000595216 ms y hash de dataset presente. Suite offline: 19 tests aprobados. Compose y git diff --check aprobados.

El replay se ejecutó manualmente para verificar el flush compartido; no se importó ni activó un flow nuevo en Kestra durante esta verificación.
