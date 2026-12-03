# Ventanas comparables de CV y replay ampliado

## Cambio de escala

El replay `nov2019_2048ssd_20261202` selecciona 2048 SSD por SHA-256, sin usar labels. Snowflake confirmó 50 204 observaciones de noviembre. Los ocho lotes contienen respectivamente 7431, 7674, 5787, 5804, 5823, 5819, 5848 y 6018 observaciones por escenario. Clean y drift suman 100 408 clasificaciones esperadas. La ausencia de observaciones del 9 al 12 de noviembre en la cohorte se conserva, no se interpola.

El default del flujo pasa de 64 a 2048 SSD. El replay de dos SSD se conserva como smoke test y no se sobrescribe. El modo 0 de población completa continúa siendo explícito.

La puntuación admite `prediction_workers` (1–16, default 4). Solo hay concurrencia dentro del lote. Los lotes siguen secuenciales. Cada thread dispone de sesión HTTP propia, se espera a las solicitudes en vuelo incluso si falla alguna y no se marca puntuado el lote hasta completar todas sus filas. Los reintentos recuperan JSONL durables y clasificaciones SQL. La ingestión publica todos los archivos de un commit, sincroniza sus directorios y solo entonces borra los inputs pendientes. Cada archivo conserva fsync de datos y logs MDC individuales. Si falla la publicación de un archivo, no se reconoce ningún input de ese chunk. También evita reenviar entradas completas en el MERGE de eventos, que no las usa. La ingestión mantiene MERGE transaccional e idempotencia, ahora con lotes de hasta 1024 registros y aproximadamente 12 MiB de payload para reducir round trips sin acumular todos los inputs en memoria.

No se asume que 2048 SSD garanticen 20 eventos en cada prefijo. Los eventos se cuentan de forma única por SSD, no sumando filas positivas ni conteos diarios. La nueva cohorte permite medir desempeño con eventos, pero los checkpoints tempranos pueden seguir sin soporte suficiente para una alerta conceptual.

## Artefacto necesario

PSet 3 `src/experimentos.py` guarda OOF fuera de MLflow en `/datos/oof/04/xgboost_optimizado.parquet` y el JSON homónimo. El run tuning correspondiente es `01d872ac943c4a82803021a442e6a852`; el champion final es run `ee39486d8f394a31898a059488f704eb`, versión 5. Se consultaron ambos listados de artefactos MLflow y no contienen archivos OOF. El usuario está solicitando los archivos al responsable del H200. No se sustituyen con predicciones del modelo final sobre su entrenamiento.

Columnas OOF reales, verificadas en PSet 3: SSD_KEY, OBSERVATION_DATE, DAYS_TO_FAILURE, TARGET_30D, score y pliegue. La referencia se reconstruye desde los OOF originalmente producidos y hereda sus defectos de partición, incluido julio. No equivale a corregir ese entrenamiento.

La OBT de Snowflake tiene labels pero no las predicciones de los modelos de cada fold. Los promedios CV registrados no permiten reconstruirlas.

## Construcción de la referencia

`monitoreo/cv_windows.py` toma el Parquet OOF y su JSON, el manifest de producción y el esquema de episodios original. Para cada mes completo de OOF que pertenezca a un solo fold:

1. Selecciona por hash el mismo máximo de SSD que la cohorte de producción, sin estratificación por target.
2. Construye prefijos anclados al inicio del mes con el mismo número de días calendario que los prefijos de noviembre.
3. Omite un prefijo si el mes no tiene suficientes días. Por ejemplo, febrero no representa una ventana de 30 días.
4. Recalcula PR-AUC por evento sobre todo el prefijo, reiniciando episodios únicamente al comienzo del mes, igual que al comienzo del replay de noviembre.
5. Guarda filas, eventos, fold, mes y PR-AUC. Solo usa ventanas con al menos 20 eventos para la distribución de referencia. Exige al menos cuatro ventanas elegibles para proponer el percentil inferior 10 %.

La selección histórica usa el universo de SSD presentes en OOF (filas etiquetadas), mientras la cohorte de producción puede incluir filas sin target. Esto aproxima el tamaño de cohorte y no garantiza idéntica composición. Debe revisarse antes de declarar la calibración válida.

Se conservan media y std recalculadas (std muestral con ddof=1) y también las estadísticas CV originales. El percentil es un umbral **provisional descriptivo**, no una tasa de falsas alarmas validada. Los SSD se repiten entre meses, la configuración fue elegida mediante tuning y hay deriva temporal real. No son ocho ensayos independientes. El calendario, la exposición faltante, la población y el entrenamiento de cada fold tampoco son idénticos a noviembre. Igualar duración y esquema de episodios resuelve la incompatibilidad básica de ventana, pero no elimina esos factores.

No se inventa un límite positivo cuando media−2std es negativo. La integración acepta el percentil solo cuando hay soporte de referencia y de producción. El informe sigue registrando la media y std, método de umbral, run, hash del OOF y motivo si la comparación no es elegible. Un límite cero continúa siendo no útil para una alerta de caída.

## Importación cuando lleguen los archivos

Ejecutar en el mismo entorno Python del worker o montar los archivos en él. Debe usarse el manifest de la simulación que se desea comparar:

```sh
PYTHONPATH=src/main/python \
python3 -m monitoreo.cv_windows \
  --oof /ruta/xgboost_optimizado.parquet \
  --metadata /ruta/xgboost_optimizado.json \
  --simulation-dir src/res/operational/simulations/nov2019_2048ssd_20261202 \
  --output src/res/operational/simulations/nov2019_2048ssd_20261202/monitoring_cv_windows.json
```

El comando crea el archivo sin sobrescribir uno existente. Los Parquet OOF pueden ser grandes y requieren memoria para el conjunto de columnas de evaluación. El monitor detecta ese archivo y valida run, tamaño de cohorte, duración y scope antes de usar cada ventana. Reejecutar `monitoreo.cli all` actualiza MONITOREO con la referencia comparable. Mientras falte, la comparación original sigue inhabilitada.

## Validación de comportamiento

Los tests prueban duración de prefijos, rechazo de un mes demasiado corto, ventanas con pocos eventos, asociación de runs, rechazo de cohortes incompatibles y disparo por un umbral empírico válido. Los datos sintéticos prueban el mecanismo, no calibran el umbral del champion. El replay usa únicamente predicciones reales y labels históricos con liberación a los 30 días. La demostración calibrada de alertas conceptuales queda pendiente del OOF real y de su soporte observado.

### Soporte observado del replay ampliado

La consulta independiente sobre la cohorte congelada confirmó 50 204 filas, 144 filas positivas, 14 SSD con target positivo y **10 SSD anticipables**. No se suman eventos diarios repetidos. Es una mejora sustancial frente a cero eventos de la prueba mínima, pero continúa por debajo del gate conservador actual de 20 eventos para una alerta conceptual. Ese gate no proviene de la rúbrica, es una decisión de soporte que debe calibrarse con los OOF. No se reduce automáticamente para obtener una alerta.

La deduplicación de episodios corresponde al evaluador de desempeño. La API conserva todas las decisiones diarias y no implementa por sí sola un sistema de tickets ni la supresión operacional de notificaciones de mantenimiento. Las alertas de monitoreo por lote son otro mecanismo distinto.

Los p-values KS se conservan como respaldo exploratorio: los SSD-días tienen dependencia temporal y no representan observaciones independientes. Tampoco se interpreta el percentil histórico como una probabilidad formal de falsa alarma. El importador permite `--min-events` para una política de soporte explícita, pero su default continúa en 20 y debe alinearse con `alertas.yml` tras calibración.

## CSV recibidos durante esta implementación

El commit `37d69c69ea11d583d63817835d768b6d70ef657e` aporta `costo_por_pliegue.csv` y `costo_cv_resumen.csv`. Se validaron todos los 550 grupos modelo/k y su fórmula económica. Se conservaron en `pset3_costos_cv/` y su referencia de champion se incorpora a MONITOREO/Grafana, con comparación deshabilitada por diferencias de ventana/política y falta de run ID en los CSV. Son resultados agregados de costo, no OOF fechados.

El importador ahora acepta CSV o Parquet con las seis columnas OOF. Rechaza explícitamente un CSV de costos agregados como fuente de ventanas. No es una limitación del formato de archivo, sino de la información que contienen las filas.

## Replay ampliado completado

Kestra `4ch5ilfyIhMDi0BgLyFPxg`: **SUCCESS**. Se verificaron en Snowflake 100 408 clasificaciones únicas (50 204 por escenario), sin fallback, y 16 evaluaciones maduras sin ninguna prematura. Las 5823 filas del lote 5 alterado tienen edad +365 y ninguna otra feature cambia. El prefijo final tiene 10 eventos anticipables. PR-AUC por evento final: clean **0,0057209047**, drift **0,0054217414**. No se interpreta esa diferencia como significación ni como prueba de deriva conceptual.

Los ocho lotes clean también generan alertas PSI (32, 30, 75, 96, 75, 96, 96 y 57 features respectivamente). La edad del lote 5 pasa de PSI 2,9721 a 6,8265, aunque ya estaba por encima de 0,25 sin alterar. Por tanto el detector distingue la magnitud del cambio, pero la política actual no satisface «solo el lote inducido alerta». No se oculta ese resultado ni se calibra con el lote alterado. Requiere investigar deriva temporal real, representatividad de la referencia y controles limpios independientes. La calibración conceptual sigue pendiente del OOF fechado y de soporte suficiente.

Snapshots: `simulacion_2048ssd_live.json` y `monitoreo_2048ssd_live.json`. Grafana ahora consulta esta cohorte mediante la selección persistida en el `.env` local. La corrida de dos SSD se conserva como smoke test separado.
