# Fixture etiquetado extraído de Snowflake

Origen: S_CDATOS_PSET2.S_CDATOS_PSET2_OBT.OBT_MC1_RN, lectura autorizada con el convenio de credenciales de snowflake_io.py. No se modificó ninguna tabla. Query ID: 01c8ce71-0004-efab-0000-7599002bf216.

## Selección y preprocessing

Se eligieron 16 SSDs con alguna observación anticipatable (DAYS_TO_FAILURE 7–30) y 16 sin ella dentro de noviembre de 2019. Orden determinista por SHA256(SSD_KEY); se recuperaron TODAS las filas etiquetadas de esos discos dentro de la misma ventana de prueba de PSet 3. No es una muestra aleatoria representativa: está enriquecida por evento para probar la métrica.

662 filas, 32 SSDs, 16 eventos anticipatables. Se preservan metadatos SSD_KEY/OBSERVATION_DATE/DAYS_TO_FAILURE/TARGET_30D para evaluar; solo las 419 columnas de feature_names_in_ se pasan al pipeline completo guardado. DAYS_SINCE_FIRST_SEEN se calcula sobre el historial anterior completo del disco antes de filtrar noviembre, como datos.sql_extraccion de PSet 3. Features float32; sin imputar, escalar ni ajustar nuevamente el modelo. SQL, hash dataset y referencia quedan versionados en tests/fixtures.

La muestra reproduce el protocolo del test de noviembre; no se incluyen observaciones de otros meses en el conteo de episodios ni se afirma que el test completo original se haya reproducido. La tabla actual tiene su propio hash de extracción; no se presupone identidad con el snapshot completo de entrenamiento.

## Métrica y registro

Se usó pipeline.curva_evento de PSet 3: 400 umbrales, episodios de 30 días, acierto con anticipación 7–30 días, denominador de eventos anticipatables.

PR-AUC del fixture = 0.20944940476190477. NO es el PR-AUC 0.01937829472098547 del test completo champion: la población y selección son diferentes.

Se registró fixture_pr_auc_evento en experimento separado ssd-failure-mc1-fixtures, run 492480fdb2dd4d9fb020aef30cb434d0, con fase=validacion_fixture, hash dataset, hash SQL, filas, eventos y source_run_id. No se cambiaron métricas del run de entrenamiento ni aliases champion/challenger.

El test offline carga el modelo save_model, verifica SHA256 del Parquet, grain, dos clases, número de features/eventos y reproduce la referencia dentro de atol=rtol=1e-6. La tolerancia cubre diferencias numéricas CPU/GPU float32; no permite comparar datasets distintos. Después de grabar el golden no se consulta Snowflake ni MLflow durante pytest.

## Nulos legítimos y contrato API

La evidencia contiene nulos en 63 columnas marcadas required en la firma, sobre todo MEAN_SHIFT. Required exige que exista la columna, no prueba que todo valor de la población sea no nulo. Se corrigió Pydantic: mantiene todas las claves explícitas, permite null para medidas SMART raw/medias/shifts conforme OBT y XGBoost y conserva límites de conteos, edad y flags. Un test valida las 662 filas contra el contrato API completo. No se reemplaza null por cero.

## Reejecución

Desde pset_4, entorno requirements.txt:

```bash
PYTHONPATH=src/main/python python src/main/python/registry/extract_labeled_fixture.py
python src/main/python/registry/record_fixture_metric.py --tracking-uri http://127.0.0.1:5050
PYTHONPATH=src/main/python python -m pytest tests/
```

La extracción lee credenciales de la configuración Compose local de Spark sin imprimirlas; puede consumir warehouse. La segunda instrucción crea una corrida nueva de validación. No regenerar el fixture automáticamente en CI: los tests deben comparar el artefacto fijo versionado.
