# Simulación de producción del PSet 4

## Datos y límites temporales

Fuente: `S_CDATOS_PSET2.S_CDATOS_PSET2_OBT.OBT_MC1_RN`. Se reutiliza el holdout de noviembre de 2019, después del entrenamiento hasta septiembre y del embargo de octubre del PSet 3. El memo PSet 1, páginas 1 y 3–4, fija una predicción diaria por SSD, horizonte de 30 días y embargo temporal. Es una reproducción histórica, no un nuevo test independiente para selección de modelos.

La consulta de cobertura a Snowflake del 2 de diciembre de 2026 encontró:

| Mes de 2019 | Filas | Target 0 | Target 1 | Target nulo |
|---|---:|---:|---:|---:|
| Noviembre | 4 446 996 | 4 248 480 | 15 774 | 182 742 |
| Diciembre | 4 316 889 | 164 277 | 3 616 | 4 148 996 |

Noviembre contiene las 4 264 254 filas etiquetadas del test de PSet 3. No se asume que diciembre sea un segundo mes completamente evaluable. Su elevada censura impide formar ocho semanas igualmente etiquetadas. La selección operacional incluye observaciones con target nulo, que se cuentan y se excluyen únicamente al evaluar.

La cohorte se selecciona ordenando `SHA2(SSD_KEY,256)` sin consultar labels. Por defecto se usan 64 SSD, configurable mediante `disk_limit`. El valor 0 solicita explícitamente todos los SSD y puede generar millones de llamadas individuales. Una muestra pequeña prueba la integración, pero no estima de manera fiable el desempeño sobre fallas raras. La pertenencia a la cohorte se determina retrospectivamente con presencia en noviembre.

## Ocho lotes y reloj histórico

`simulacion/batches.py` reparte las fechas observadas de la cohorte entre ocho períodos consecutivos no superpuestos. Conserva los huecos del calendario y no inventa observaciones. La cohorte pequeña observada carece de filas entre el 9 y el 12 de noviembre. La validación inicial detectó que dividir el calendario en bloques fijos producía un lote vacío. El algoritmo final balancea por fechas realmente observadas y exige al menos ocho fechas.

Los límites y conteos exactos quedan congelados en `manifest.json` y en `SIMULACION_LOTES`. Cada lote se puntúa con el reloj al final de su período. Sus targets se liberan solo a `end + 30 días`, conservadoramente para todas sus filas. El flujo hace un checkpoint después de cada lote y al final avanza explícitamente al 30 de diciembre. Esta fecha pertenece al reloj simulado, no a la hora real de ejecución.

La consulta de features proyecta únicamente SSD, fecha y las 419 entradas del contrato activo. `DAYS_SINCE_FIRST_SEEN` se calcula usando el historial anterior al filtro de noviembre, igual que PSet 3. Ni `TARGET_30D` ni `DAYS_TO_FAILURE` se envían al modelo. La consulta de evaluación comprueba la madurez antes de abrir la conexión de lectura de targets.

## Deriva inducida

Se conservan dos escenarios pareados: `clean` y `drift`. En el lote 5 del escenario `drift` se suma exactamente **365.0** a `DAYS_SINCE_FIRST_SEEN` en el 100 % de sus filas. No hay aleatoriedad. Las otras 418 features, SSD, fechas y labels permanecen iguales. Ninguna tabla fuente se actualiza. Los JSONL auditados y sus hashes permiten reconstruir los inputs de ambos escenarios.

El notebook `src/main/notebooks/06_simulacion_produccion.ipynb` usa Spark y el helper `snowflake_io.py`, comparte SQL y calendario con el worker y comprueba que no cambia otra feature. Exporta Parquet pareado y calendario en `src/res/operational/simulations/notebook_drift_preview`. La ejecución de validación usó dos SSD y el contrato del champion live versión 5. Los mensajes JDBC de detección de metadatos cloud no impidieron su ejecución.

Cambiar la edad demuestra una alteración de distribución, pero no garantiza degradación de un modelo que apenas use esa feature. No se presenta como demostración de alertas ni reentrenamiento, que quedan fuera de esta fase.

## Flujo y persistencia

`src/main/kestra/flows/produccion_lotes.yml`, namespace `ssd_failure_prediction.pset4`, ejecución manual:

1. Crea tablas si faltan y congela la cohorte de features y el contrato del champion.
2. Para cada uno de los ocho lotes, llama secuencialmente a `/predecir` para ambos escenarios.
3. Ejecuta `predicciones_replay` y espera su ingestión antes de evaluar.
4. Evalúa únicamente lotes maduros y finalmente libera los targets restantes.

Inputs: `simulation_id` nuevo para cada experimento, `disk_limit`, `runtime_container` y `prediction_api_url` (default `http://api:8000`). El notebook se abre en `/opt/spark/notebooks/production` después de aplicar el montaje Compose actualizado. Para validarlo se copió al contenedor Spark existente sin reiniciarlo.

La API sigue escribiendo solo JSONL durable. El header `X-Simulation-Context` contiene identidad de simulación, escenario, SSD, fecha y lote, separado del body de features. Se valida con Pydantic. Los headers de versión y run devuelven 409 si cambia el modelo. Una simulación no acepta fallback. No carga pesos en el worker.

Kestra añade contexto a `CLASIFICACIONES`, conserva inputs deduplicados en `PREDICCIONES` y crea:

- `SIMULACION_FEATURES`: inputs congelados por simulación, SSD y fecha.
- `SIMULACION_LOTES`: calendario, madurez, conteos, configuración y estado por escenario.
- `SIMULACION_EVALUACIONES`: métricas por lote maduro, modelo, run y reloj de evaluación.

El consumidor confirma hasta 64 registros por transacción, deduplicando también la fuente del MERGE. Archiva JSONL solo después del commit. Su lock serializa ingestiones concurrentes. Los reintentos de puntuación recuperan registros SQL y JSONL pendientes/procesados. Se conserva cada UUID de clasificación, aunque sus inputs coincidan. Los procesos de simulación se serializan con lock durable.

## Métricas y alcance

Se registra AP de filas por lote solo si contiene ambas clases. Para PR-AUC, precisión, recall, F0.5 y costos **por evento**, se utiliza el prefijo maduro acumulado con las funciones originales de `training/src/pipeline.py`. Así no se reinician episodios de alerta de 30 días al cambiar de lote. No se deben promediar estas métricas acumuladas como si fueran ventanas independientes.

Se usa el umbral operativo congelado del champion. Los costos para `k=1..50` son sensibilidad al mismo umbral, no una nueva optimización ni una regla de promoción. Una ventana sin eventos anticipables devuelve PR-AUC nulo y estado explícito. Los targets nulos nunca se convierten en negativos. Los huecos de telemetría y la pequeña cohorte limitan la interpretación.

## Validación

Las pruebas automáticas cubren cobertura y huecos del calendario, frontera exacta de madurez, bloqueo antes de consultar labels, separación de metadata y features, alteración exacta, recuperación desde JSONL y MERGE de inputs repetidos. La suite se ejecuta sin MLflow ni Snowflake en CI. El flujo fue validado e importado en Kestra sin warnings. La evidencia de ejecución live se conserva junto al manifiesto de simulación y en los logs MDC de API/Kestra.

### Resultado live verificado

Ejecución Kestra `k3mC2yvy75G5Y1shgawGZ`: **SUCCESS**. Simulación `nov2019_live2_calendar_20261202`, dos SSD, 51 observaciones congeladas. Champion versión `5`, run `ee39486d8f394a31898a059488f704eb`, sin fallback. Se conservaron **102 clasificaciones** únicas, 51 por escenario, y **16 evaluaciones** maduras. Snowflake confirmó cero evaluaciones anteriores a su fecha de disponibilidad.

La comparación de inputs auditados confirmó seis filas alteradas exactamente +365 días en el lote 5, cero cambios en las otras features y cero cambios en otros lotes. Reejecutar las tareas predict del lote 5 y finish mantuvo los mismos conteos. La cohorte no contiene fallas y por tanto sus PR-AUC son nulos, sin pretender demostrar calidad predictiva o degradación. El snapshot completo está en `simulacion_produccion_live.json`.

La suite final obtuvo **34 passed**, tanto en el entorno local como en la imagen Linux Python 3.12 con `--network none`. Compose y `git diff --check` pasaron. La API y el worker fueron reconstruidos y arrancados. Spark no se reinició. El montaje persistente del notebook se aplicará cuando se recree ese servicio, sin necesidad de reconstruir su imagen.

### Revisión de junio y julio

La revisión posterior de Snowflake confirmó positivos abundantes en junio y julio de 2019, pero ambos períodos solapan el entrenamiento final del champion. PSet 2 situaba su embargo en julio, después del corte de junio. No se añaden como holdout independiente del §5. Ver `cobertura_junio_julio_2019.md` y su snapshot JSON para conteos, folds de CV y restricciones.
