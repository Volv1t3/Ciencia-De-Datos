# Trazabilidad: de una predicción a las tablas Gold (PDF §10.6)

Una fila de `CLASIFICACIONES` debe poder seguirse hasta la versión del modelo, su `run_id`, el snapshot de la OBT
con que se entrenó y las tablas Gold de las que se derivó. La cadena tiene cinco eslabones. Los cuatro primeros
quedan registrados automáticamente. El quinto, entre el snapshot y la corrida que construyó la OBT, se reconstruye
por fecha y hoy no tiene una clave explícita (ver "Hueco abierto").

## La cadena

| # | Desde | Hacia | Clave que los une | Dónde queda registrada |
|---|---|---|---|---|
| 1 | Predicción | Versión del modelo y corrida | `ID_PREDICCION` → `VERSION_MODELO`, `RUN_ID`, `DATASET_SHA256` | `S_CDATOS_PSET4.S_CDATOS_OPERACIONES.CLASIFICACIONES` (la API copia los valores del bundle cargado, `api/services/loader.py`) |
| 2 | Versión | Corrida de MLflow | `models:/ssd-failure-modelo/<versión>` → `run_id` | Model Registry del H200 |
| 3 | Corrida | Snapshot de la OBT | parámetros `datos_sha256`, `datos_tabla_origen`, `datos_fecha_corte`, `datos_filas` y tag `git_commit` | Corrida de MLflow (`registrar_corrida`, `training/src/pipeline.py`) |
| 4 | Snapshot | Tabla OBT y consulta | `manifiesto.json`: `dataset_sha256`, `tabla_origen`, `sql_sha256`, `extraido_en`, hash por archivo | Directorio del snapshot en el H200 (`/datos/obt_mc1/`), escrito por `training/src/datos.py` |
| 5 | Tabla OBT | Tablas Gold | `OBT_MC1_RN` se construye solo desde `DIM_SSD`, `DIM_DATE`, `FCT_SMART_DAILY_MC1` y `FCT_FAILURE_EVENT_MC1` | `spark/jobs/build_mc1_obt.py` (entradas fijas) y su auditoría `OBT_MC1_RUN_AUDIT` |

Las tablas Gold las genera dbt (`src/main/dbt/ssd_failure_prediction/models/gold/`), y su linaje hasta Silver,
Bronze y los ZIP originales está documentado en `docs/historial/pset_2/04_modelado_dbt.md`.

## Valores del champion en servicio

| Eslabón | Valor |
|---|---|
| Modelo y alias | `ssd-failure-modelo@champion`, versión **5** |
| `run_id` | `ee39486d8f394a31898a059488f704eb` (corrida `final_champion_xgboost`, commit `493d836`) |
| Snapshot (`datos_sha256`) | `c0b1ea5c055579e01023c006e04a040686c8a32a4f8512ceddb7070b0f2a111c` |
| Tabla de origen | `S_CDATOS_PSET2_OBT.OBT_MC1_RN`, leída desde el *share* `WXVGCFK_QF18928_S_CDATOS_PSET2_SNOWFLAKE_SHARE_1792893424527` |
| Cobertura del snapshot | 110.091.780 filas SSD-día, hasta el 2019-12-30 (`datos_fecha_corte` describe el snapshot, no el fin del ajuste) |
| Tablas Gold | `S_CDATOS_PSET2_GOLD.DIM_SSD`, `DIM_DATE`, `FCT_SMART_DAILY_MC1`, `FCT_FAILURE_EVENT_MC1` |

Fuente: `src/main/python/training/docs/corridas.csv` y `registro.json`. La API verificó en vivo que cada
clasificación guarda el mismo `DATASET_SHA256` (`registro_clasificaciones.md`).

## Cómo seguir una predicción

1. Snowflake: versión, corrida y snapshot de la predicción.

   ```sql
   SELECT ID_PREDICCION, TIMESTAMP_UTC, VERSION_MODELO, RUN_ID, DATASET_SHA256, FALLBACK
   FROM S_CDATOS_PSET4.S_CDATOS_OPERACIONES.AUDITORIA_CLASIFICACIONES
   WHERE ID_PREDICCION = '<uuid>';
   ```

   Si `FALLBACK = TRUE`, la predicción la emitió el respaldo y la cadena termina en su bundle (`src/res/models/fallback`).

2. MLflow: la corrida confirma la tabla de origen y el snapshot.

   ```python
   run = MlflowClient().get_run("<RUN_ID>")
   run.data.params["datos_tabla_origen"], run.data.params["datos_sha256"], run.data.tags["git_commit"]
   ```

3. H200: el manifiesto del snapshot debe tener el mismo hash, y `datos.cargar_dataset()` lo vuelve a verificar
   antes de entrenar.

   ```bash
   jq '{dataset_sha256, tabla_origen, extraido_en, sql_sha256}' /datos/obt_mc1/manifiesto.json
   ```

4. Snowflake: la construcción de la OBT vigente al extraer el snapshot.

   ```sql
   SELECT RUN_ID, COMPLETED_AT_UTC, MC1_OBT_ROW_COUNT, GOLD_OBSERVATION_COUNT, GOLD_SSD_COUNT
   FROM S_CDATOS_PSET2.S_CDATOS_PSET2_OBT.OBT_MC1_RUN_AUDIT
   WHERE POPULATION_CODE = 'RN' AND RUN_STATUS = 'SUCCEEDED'
     AND COMPLETED_AT_UTC <= '<extraido_en del manifiesto>'
   ORDER BY COMPLETED_AT_UTC DESC
   LIMIT 1;
   ```

5. Las tablas Gold de esa corrida son las cuatro entradas fijas de `build_mc1_obt.py`. Sus conteos
   (`GOLD_OBSERVATION_COUNT`, `GOLD_SSD_COUNT`) quedan en la misma fila de auditoría.

## Hueco abierto

El eslabón 4→5 se resuelve por fecha: el manifiesto no guarda el `RUN_ID` de `OBT_MC1_RUN_AUDIT`. Si la OBT se
reconstruyera después de extraer el snapshot, la consulta del paso 4 seguiría señalando la construcción correcta
solo mientras `extraido_en` sea fiable. Para cerrarlo sin tocar el champion actual:

1. Registrar una vez el `extraido_en` del manifiesto del H200 y la fila de auditoría que le corresponde, y
   guardarlos aquí como evidencia.
2. Para modelos nuevos, hacer que `extraer_obt` copie en el manifiesto el último `RUN_ID` exitoso de
   `OBT_MC1_RUN_AUDIT`, y que el reentrenamiento lo registre como parámetro `datos_obt_run_id` de la corrida.

Este registro todavía no existe: no se presenta como verificado.
