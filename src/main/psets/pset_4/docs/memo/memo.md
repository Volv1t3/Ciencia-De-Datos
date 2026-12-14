---
title: "PSet #4 · Documento técnico del proyecto final"
subtitle: "Antes de que falle: predicción de falla a 30 días en SSD del modelo MC1"
author: "Arellano · Guamán · Perla · Terán"
date: "Diciembre de 2026"
lang: es
---

**Video de la demostración:** <https://www.youtube.com/watch?v=TDwT9RTv42I>

Las escenas 3 a 7 (predicción y error 422, rollback del champion, alerta de deriva, revisión del reentrenamiento y
`FORCE_FALLBACK`) se reproducen con `python3 demo.py <escena>`; la cadena de datos, con `src/main/python/data_demo/manage.py run`.

**Repositorio:** `src/main/psets/pset_4/` (equivale a `proyecto_final/`; tabla de equivalencias en `docs/01_requisitos.md`).
Las cifras salen de los archivos de `docs/evidencia/`, de los notebooks `06`–`08` y de las salidas guardadas del PSet #3.
Cuando un resultado no se pudo producir, el texto lo dice.

**Respuesta corta.** En el mes de prueba (noviembre de 2019, ≈142.000 SSD MC1) el champion anticipó 42 fallas frente a 18
de la regla actual, a cambio de 100 revisiones más de discos sanos, y costó 1,9 % menos que la regla y 2,7 % menos que no
actuar (k = 20). En la operación simulada de ocho lotes sobre 2.048 SSD emitió 3 alertas y no anticipó ninguna falla.
El reentrenamiento evaluado (v7) no superó el margen de promoción. **Recomendamos no pasar el modelo a producción** y
dejar la regla R_198 operando como proceso actual y el modelo apagado con el interruptor de respaldo (sección 9).

# 1. Problema y formulación

El mantenimiento de SSD se prioriza por antigüedad: el equipo de almacenamiento/SRE reemplaza en emergencia los discos que
fallan sin aviso, con degradación del servicio mientras el arreglo se reconstruye. La pregunta del PSet #1 se mantiene:
¿una alerta con 30 días de anticipación permite hacer el mismo trabajo antes y a menor costo que la regla actual?

| Elemento | Decisión final | Cambio respecto al PSet #1 |
|---|---|---|
| Unidad | SSD-día del modelo MC1 (40,4 % de los ≈500.000 SSD y 37,8 % de las fallas) | Sin cambio |
| Target | `TARGET_30D` = 1 si la primera falla llega entre 1 y 30 días después; censura explícita (`CENSORED`, `POST_FAILURE`) | Sin cambio |
| Horizonte y anticipación | 30 días; una alerta abre un **episodio** de 30 días y es acierto si la falla llega 7–30 días después | Episodios repetibles en lugar de uno por disco (EDA, hallazgo 6) |
| Métrica técnica | PR-AUC por evento para seleccionar; F0,5 por evento para operar | Sin cambio |
| Métrica de negocio | Costo por 1.000 SSD-mes = 1.000 · [FP + k · FN] / exposición, con C_FP = 1 y C_FN = k | Se fija **k = 20** para las reglas de promoción y retirada; se reporta k ∈ [1, 50] |
| Línea base | Regla de umbral sobre `R_198` (sectores no corregibles), elegida por PR-AUC univariada; además "no actuar" y un dummy | El PSet #1 no podía fijar el atributo antes de la EDA |
| Umbral | Presupuesto de alertas por 1.000 SSD-mes elegido con las predicciones OOF de la CV y convertido en τ sin etiquetas; el champion opera con τ = 0,835 (2,55 alertas por 1.000 SSD-mes) | Reemplaza τ\* = 1/(1+k), que suponía probabilidades calibradas por fila |
| Acción | `alerta_preventiva_revision_y_migracion` u `operacion_normal`; la alerta es un ticket de diagnóstico, no una orden de migración | Se rebaja de "migrar" a "revisar" por la precisión observada |
| Juicio humano | SRE confirma redundancia, criticidad y repuestos antes de intervenir; revisa una muestra semanal de falsas alertas y las fallas omitidas; controla `FORCE_FALLBACK`; firma la promoción de cada versión | Se agregan el dictamen de promoción y la revisión de omisiones |

El detalle de cada cambio (antes, ahora, motivo, evidencia y archivo) está en `docs/cambios.md` (Anexo A).

# 2. Arquitectura end-to-end

![Arquitectura del proyecto. Línea continua: flujo de datos y predicciones; discontinua naranja: reentrenamiento con aprobación humana.](figuras/arquitectura.png){width=92%}

**Flujo.** (1) Kestra (`datos_end_to_end`) lanza las tres ingestas Bronze como subflows, después `dbt build` del proyecto
completo y por último el job `build_mc1_obt.py`. Un fallo en una etapa detiene las siguientes. (2) `src/datos.py` extrae
la OBT a Parquet en el H200, con manifiesto y SHA-256; el entrenamiento registra corridas y versiones en MLflow.
(3) La API carga `models:/ssd-failure-modelo@champion`, consulta el alias cada 60 s y escribe cada predicción en un JSONL
con `fsync` antes de responder. Kestra (`predicciones_replay`, cada 5 min) lo sube a Snowflake con un `MERGE` idempotente.
`produccion_lotes` reproduce noviembre en ocho lotes y llama a la API. (4) Después de cada lote, `monitoreo` calcula PSI,
KS, calidad y costo, escribe `MONITOREO` y emite alertas en el log de Kestra; un exportador las publica en Prometheus y
Grafana las muestra con anotaciones. `reentrenamiento` decide con la política, entrena en el H200 por SSH, registra el
challenger y se detiene en una pausa de 24 h hasta el dictamen humano.

**Dónde corre cada parte.** Kestra, dbt, Spark, la API, Prometheus y Grafana están en `docker-compose.yml`. El registro
MLflow de producción vive en el H200 (Postgres y artefactos del PSet #3), porque migrarlo cambiaría versiones y `run_id`.
El Compose levanta además un MLflow local vacío con el mismo comando. Para la demostración, la API también corre en el
H200 junto al registro (`docker-compose.api.yml`), con acceso por túnel SSH.

**Credenciales.** Ninguna credencial vive en el repositorio: el `.env` es privado y la plantilla solo tiene marcadores.
Kestra, dbt y Snowpark Connect se autentican con el mismo *programmatic access token* (PAT) de Snowflake, que también se
usa como password JDBC. El flujo `verificar_snowflake` (`SELECT 1 AS AUTH_OK`, ejecución `3moOtWkTTlZ3MjLvTQoUyT`) comprueba
la conexión sin escribir. Se cambió porque Bronze todavía usaba el password humano y fallaba con MFA
(`docs/evidencia/pat_ingestion.md`).

# 3. Datos

**Ingesta, retries y backfill.** La fuente son tres ZIP de Tianchi (135,8 M filas SMART en 2018, 137,3 M en 2019 y
16.305 etiquetas). `bronze_ingestion.yml` valida el contrato de 105 columnas antes de subir. Reparte los días en paquetes
de dos meses (6 en paralelo, días en secuencia, un CSV en disco por *worker*) y hace `MERGE` por
`(SOURCE_ARCHIVE, SOURCE_FILE, SOURCE_ROW)` con `SOURCE_SHA256`. Al final reconcilia stage contra Bronze y falla si falta una
fila. Los errores transitorios de Snowflake tienen *retry* exponencial (3–4 intentos, hasta 5 min de espera) y
`warningOnRetry`; los deterministas de la fuente no se reintentan. El *backfill* usa `requested_start_date/end_date` y es
idempotente.

**Corrección del PSet #2 (orquestación e infraestructura).** Las observaciones fueron que los ZIP se dejaban a mano, que
Kestra no encadenaba dbt ni Spark y que los flows se importaban a mano. Ahora:

- `datos_end_to_end` ejecuta, en una sola ejecución padre, las tres ingestas Bronze como subflows, después `dbt deps` y
  `dbt build` del proyecto completo con sus tests, y por último `build_mc1_obt.py` en `snowpark-connect`. Cada subflow
  espera a que termine el anterior y propaga sus fallos: si falla dbt, Spark no arranca. No hay *retries* alrededor de los
  *rebuilds* completos; Bronze conserva los suyos.
- Los ZIP ya no se copian: Kestra lee los del PSet #2 por un *bind mount* de solo lectura (`PSET2_RAW_DIR`), y si la ruta
  no existe el arranque falla en vez de crear una carpeta vacía.
- `bronze_ingestion.yml` tiene un `Schedule` diario (02:00, carga el día anterior por el mismo backfill por fechas),
  desactivado: la fuente es un histórico cerrado y no llegan archivos nuevos. Se activa con una fuente viva.
- `python3 src/main/python/data_demo/manage.py run` valida los YAML contra el servidor de Kestra, los importa y lanza la
  cadena; devuelve el `EXECUTION_ID`. Con `--sample-ingestion` repite un día de cada año en Bronze y sigue reconstruyendo
  el dbt completo y la OBT; es el modo del video, porque la carga completa no cabe en 7 minutos.

Comprobado sin escribir en Snowflake: el planificador encontró 361 + 355 CSV SMART y uno de etiquetas, Kestra validó e
importó los flows, y `dbt parse` pasó (17 modelos, 139 tests, 3 *sources*). La reingesta completa, `dbt build` y la
publicación de la OBT no se ejecutaron en esas comprobaciones (`docs/06_demo_datos.md`). El trigger de Bronze sigue
manual porque la fuente es un histórico cerrado sin endpoint de descarga. Si la fuente fuera viva, la frecuencia sería un
`Schedule` diario que cargue el día anterior.

**Calidad.** Las decisiones salen de métricas medidas sobre Silver base:

| Problema medido | Decisión |
|---|---|
| 17 atributos (34 columnas) 100 % nulos en 2018 y 2019; 12 más nunca reportados por MC1 | Se eliminan de las tablas procesadas; MC1 queda con 22 atributos (44 columnas) |
| 490.285 filas de 2018 (0,36 %) y 635 de 2019 sin ninguna medición | Cuarentena en tablas de auditoría; un test prueba limpio ∪ auditoría = original |
| Nulos estructurales: el patrón dominante cubre ≥ 99,4 % de cada modelo | **No imputar**: el nulo significa "este modelo no reporta el atributo". La API acepta `null` en esas medidas |
| 115.017 `disk_id` de 2018 aparecen con más de un modelo | Clave `ssd_key = SHA-256(disk_id ‖ model_code)` |
| 0 duplicados por SSD y día | No se deduplica; la unicidad se impone con tests en Gold y en Spark |
| Prevalencia de falla MC1: 0,105 % en 2018 frente a 0,404 % en 2019 | Obliga a validación temporal (sección 4) |

**Capas y star schema.** Bronze guarda cada fila como `VARIANT` de texto (copia fiel de la fuente). Silver base tipa con
`TRY_TO_*` y es incremental por `MERGE`; Silver procesada aplica la política de nulos y separa MC1. Gold tiene dos
dimensiones conformadas (`DIM_SSD`, `DIM_DATE` continua) y hechos con grano **un SSD en un día de observación**
(`FCT_SMART_DAILY_*`) y **una falla confirmada** (`FCT_FAILURE_EVENT_*`). El hecho de fallas va aparte porque un disco
puede fallar un día sin telemetría. Los hechos siguen duplicados en versiones ALL y MC1 (observación del PSet #2): cambiarlos
a un filtro por dimensión obliga a reconstruir la OBT del champion, y se deja como deuda.

**OBT.** Grano: un SSD MC1 por día, el mismo que `FCT_SMART_DAILY_MC1`. Tiene 847 columnas: 22 atributos × 19 columnas
(valor del día, medias, conteos, tendencia `MEAN_SHIFT` y *flags* en ventanas de 7/14/30 días calendario con
`rangeBetween`) × representación R/N, más la etiqueta. Antes de publicar, el job valida el grano de entrada, dimensiones
sin duplicados ni huérfanos (`left_anti`) y **conteo antes del join = conteo después**. Revalida la tabla ya escrita
(ventanas en rango, etiquetas recalculadas) y la paridad R/N con `exceptAll`. Publica con `CREATE OR REPLACE … CLONE` y
registra cada intento en `OBT_MC1_RUN_AUDIT`. El job es PySpark sobre **Snowpark Connect**: el plan se ejecuta en
Snowflake y no en el clúster de Compose (observación del PSet #2). Se mantiene así porque la OBT del champion
(`OBT_MC1_RN`, 110.091.780 filas) es la del snapshot con el que se entrenó; rehacerla en el clúster local rompería esa
trazabilidad. La lógica sí se prueba sin Snowflake: `test_build_mc1_obt_contract.py` corre el job en PySpark `local[1]`
sobre un *fixture* sintético. Comprueba 847 columnas en RN y 429 en R y N, ventanas por días de calendario, contadores de
inconsistencia en cero y paridad R/N.

**Batch frente a streaming.** La fuente llega como un archivo diario, las features son ventanas de días y la acción se
planifica con semanas de margen. Streaming añadiría broker, estado por disco y datos tardíos sin cambiar ninguna decisión.

# 4. Modelado

**Hallazgos de la EDA que cambiaron el experimento** (entrenamiento/CV, 100,6 M filas):

| Hallazgo | Consecuencia |
|---|---|
| 0,25 % de filas positivas (406 negativas por positiva); fallan 4,7 % de los discos | PR-AUC por evento; submuestreo de discos sanos (15 %) solo al entrenar |
| Prevalencia por semestre 0,087 % → 0,661 %; edad mediana 81 → 563 días | CV temporal con embargo; umbral por presupuesto, no τ fijo |
| Los *outliers* concentran las fallas (lift 46× en R_197, 18× en R_198) | No se eliminan; árboles con valores crudos |
| R gana a N en PR-AUC por evento en 22 de 22 atributos; N es constante en 13 | Variante R: 419 features |
| Mejor atributo: R_198, 4,2× el azar | Línea base de negocio = umbral sobre R_198 |
| Con un episodio por disco, solo 70 de 1.099 discos que fallan tienen su primera alerta a 7–30 días | Episodios de 30 días repetibles |

**Features y fuga.** Se añadieron `DAYS_SINCE_FIRST_SEEN` (edad; la de mayor \|SHAP\| del champion) y
`N_CRITICAL_DEGRADING_30D` (contadores críticos en aumento). Pruebas de no-fuga: `fecha − edad` es constante en los
195.493 discos; truncar los datos en 2019-03-31 deja idénticas las 69,3 M filas anteriores. Las ventanas recalculadas solo
con días ≤ t coinciden con la OBT en el 100 % de 257.093 filas. `verificar_sin_fuga` excluye `SSD_KEY`, `TARGET_30D` y
`DAYS_TO_FAILURE`.

**Validación.** `EmbargoTimeSeriesSplit`: 4 pliegues de 2 meses (feb–sep 2019), ventana expansiva y 30 días de embargo.
Octubre de 2019 es embargo y noviembre (4,26 M filas, 990 eventos) es la prueba. **Infracción registrada:** el PSet #2
fijaba julio de 2019 como embargo, pero la CV y el ajuste final lo usaron. Por eso junio y julio no sirven como prueba fuera
de tiempo (`docs/evidencia/cobertura_junio_julio_2019.md`).

| Modelo (CV PR-AUC por evento) | Por defecto | Optimizado (Optuna TPE, 30 configuraciones completas) |
|---|---:|---:|
| Regla R_198 (línea base) | 0,0155 ± 0,0181 | — |
| XGBoost | 0,0099 ± 0,0045 | **0,0205 ± 0,0192** |
| Random forest (XGBRF) | 0,0120 ± 0,0097 | 0,0203 ± 0,0174 |
| MLP | 0,0109 ± 0,0062 | 0,0152 ± 0,0129 |
| Logística L2 / TabPFN / dummy | 0,0084 / 0,0080 / 0,0031 | — |

Ningún candidato por defecto superó a la regla. El tuning regularizó (XGBoost: `max_depth` 3, `learning_rate` 0,01; brecha
train−CV de 0,209 a 0,050). La regla de selección quedó escrita antes de la prueba: champion = mayor media de CV.

| Modelo ganador | Valor |
|---|---|
| Champion | XGBoost optimizado, `ssd-failure-modelo` **v5**, run `ee39486d8f394a31898a059488f704eb`, commit `493d836` |
| Snapshot | `OBT_MC1_RN`, corte 2019-12-30, SHA-256 `c0b1ea5c…a111c` |
| Challenger del PSet #3 | Bosque optimizado, v6, run `b69b085d65324ddb8a6b11aa65e7c5e8` |
| Prueba de noviembre | PR-AUC por evento 0,0194 (challenger 0,0106, regla 0,0102); en su presupuesto: 42 aciertos en 354 alertas, precisión 11,9 %, recall 4,2 %, F0,5 0,087 |

La ventaja del champion no es robusta: la diferencia con el challenger es 60 veces menor que la desviación entre pliegues.
La prueba se evaluó tres veces durante el PSet #3.

# 5. Despliegue

**Patrón: batch diario con lista semanal.** La decisión es una cola de revisión que se planifica en la reunión de
mantenimiento de los lunes, y la ventana útil de una alerta es de 7 a 30 días. La telemetría llega una vez al día por
disco. El volumen es ≈148.000 SSD-día diarios en MC1 (4,45 M filas en noviembre de 2019). Una predicción de hasta una
semana de antigüedad todavía cae dentro de la ventana útil, pero cada día de retraso recorta los 23 días en que una alerta
puede acertar; por eso se puntúa a diario y se consolida la lista semanal. El patrón online solo convendría con un
horizonte de horas, una acción automática (sacar el disco de un RAID) y telemetría continua por broker.

**Servicio.** FastAPI expone `GET /salud`, `GET /modelo` y `POST /predecir`. El esquema Pydantic se genera de la firma
MLflow de la versión cargada: 419 floats estrictos y finitos, sin columnas extra, `null` solo donde la OBT tiene
faltantes legítimos, conteos de ventana en [0, N], *flags* en {0, 1} y edad entera no negativa. No hay categorías de texto,
así que el caso de "categoría desconocida" se prueba con *flags* fuera de {0, 1}. Cambiar de versión no reconstruye la imagen.

```text
POST /predecir      # 419 campos; null donde la OBT tiene faltantes legítimos
{"DAYS_SINCE_FIRST_SEEN": 667.0, "R_1": 0.0, ..., "R_198_MEAN_SHIFT_30D": null}

200 {"id_prediccion": "<uuid4>", "probabilidad": 0.678, "decision": false,
     "accion": "operacion_normal", "version_modelo": "5", "umbral": 0.835,
     "run_id": "ee39486d8f394a31898a059488f704eb", "fallback": false}

422 (sin DAYS_SINCE_FIRST_SEEN)
{"detail": [{"type": "missing", "loc": ["body", "DAYS_SINCE_FIRST_SEEN"], ...}]}
```

Cada respuesta se escribe en un JSONL durable antes de devolver 200 (503 si falla el disco). Kestra lo carga en
`PREDICCIONES` (una fila por hash de entradas, con `VERSION_MODELO` y `RUN_ID` NOT NULL) y en `CLASIFICACIONES` (una fila
por UUID con probabilidad, umbral, decisión, versión, `run_id`, `DATASET_SHA256`, fallback y `LATENCIA_MS`). La vista
`AUDITORIA_CLASIFICACIONES` une ambas. La latencia de inferencia registrada fue de 9,4 ms; por el túnel al H200, de
46–109 ms ida y vuelta.

**Pruebas.** `tests/` tiene 119 funciones de prueba; con los casos parametrizados, pytest recolecta 121, todas en verde en un contenedor Python 3.12 sin red (13-12-2026). La corrida de CI [49167564445](https://github.com/Volv1t3/Ciencia-De-Datos/actions/runs/49167564445) cubrió las 119 anteriores, en el host y dentro de la imagen.

- Contrato: 200, y 422 por campo faltante, tipo incorrecto, columna extra o *flag* fuera de vocabulario.
- Modelo: el modelo exportado con `save_model` reproduce la PR-AUC por evento de una muestra fija etiquetada de 32 SSD
  (662 filas, 16 eventos): 0,2094, registrada en un experimento aparte con atol = rtol = 1e-6. La tolerancia solo cubre
  diferencias float32 entre CPU y GPU, porque la muestra y el modelo son fijos. Esa muestra está enriquecida por diseño,
  así que su PR-AUC no es la de la población.
- Negocio: un score igual o mayor que τ produce alerta preventiva y uno menor, operación normal. Las restricciones de
  dominio rechazan conteos fraccionarios y edades negativas. No se asumió monotonicidad que XGBoost no tenga como
  restricción, pero sí se comprueba la dirección sobre el champion v5 real y la muestra fija: con R_198 y sus medias
  7/14/30 días en su máximo de la muestra, la probabilidad sube (0,69 → 0,85 en la fila probada, y sube en las 662
  filas); y la mediana de los días con falla en 30 días (0,76) supera a la de los demás (0,65). R_197 vale 0 en toda
  la muestra, así que esa prueba no la ejercita.
- Respaldo: si falla la carga, o con `FORCE_FALLBACK=true`, responde la línea base con `fallback: true`.
- Auditoría, idempotencia del consumidor y rollback.
- Orquestación de datos: el runner respeta el orden Bronze → dbt → OBT, propaga fallos, distingue los modos completo y
  acotado, monta la *landing* de solo lectura y elige el PAT como credencial.

**Fuera de CI:** el servidor MLflow, Snowflake, Kestra, el H200 y Grafana. CI usa fixtures versionados y dirige MLflow a
un puerto cerrado.

**CI/CD.** `PSET 4 CI` corre en cada push y PR: instala dependencias, ejecuta pytest, construye las imágenes de la API y
de la ingesta y vuelve a correr la suite dentro de la imagen con `--network none`. `PSET 4 CD` se dispara solo cuando CI
termina en verde en `master` y publica la API en GHCR con el SHA como tag. Última corrida: CI
[49163755097](https://github.com/Volv1t3/Ciencia-De-Datos/actions/runs/49163755097) y CD
[49164252113](https://github.com/Volv1t3/Ciencia-De-Datos/actions/runs/49164252113), ambas en verde, sobre `e69883d`.
Imagen publicada: `ghcr.io/volv1t3/ciencia-de-datos:e69883dab34b35636679ea650aee722217f7d888`.

![GitHub Actions en verde: CI \#33 y CD \#4 sobre `master` (`e69883d`), y la imagen publicada en GHCR con el SHA del commit como tag.](figuras/ci_actions.png){width=48%}

# 6. Versionado, reentrenamiento y despliegue continuo

**Regla de promoción** (`registry/transitions.py`). Con k = 20, el challenger reemplaza al champion solo si
C(champion) − C(challenger) > desv(d_f). Ambos costos se miden en la misma ventana etiquetada (mismas filas, eventos,
exposición y snapshot, verificados por hash). Cada modelo usa el presupuesto de alertas de su propia CV, y el umbral
se calcula sin etiquetas. d_f es la diferencia de costo por pliegue de la CV; si el challenger comparte el perfil de
CV del champion, se usa la desviación del costo del champion. Un empate se rechaza. La regla usa la métrica de negocio y
no PR-AUC, porque es lo que decide el patrocinador.

**Disparador** (`src/res/config/retraining/politica.yml`).

- Por desempeño: dos prefijos maduros consecutivos con costo del modelo mayor que el de no actuar, o caída de PR-AUC
  cuando la referencia de CV es comparable, con ≥ 20 eventos anticipables en cada prefijo.
- Por calendario: cada 8 lotes maduros.
- El PSI solo abre un diagnóstico: la deriva de datos sin caída de desempeño no reentrena.
- Solo se usan lotes cuyo target maduró (fin del lote + 30 días).

**Ventana:** histórico completo expansivo desde 2018-01-03 hasta el inicio del *holdout* menos 31 días. Fallan pocos
discos y conservar historia conserva eventos. Se usan el mismo `src/pipeline.py` y los hiperparámetros del champion,
sin repetir el tuning.

**Flujo** `reentrenamiento.yml`. Se dispara por el éxito de `produccion_lotes` y los domingos a las 03:00.

1. `decision` aplica la política.
2. `entrenamiento_y_comparacion` entrena en el H200 por SSH (ejecutor con llave y `BatchMode`). Registra la corrida con
   `fase=reentrenamiento` y el motivo, crea la versión con alias `challenger` y evalúa ambos modelos en el mismo lote.
3. `dictamen` es una pausa de hasta 24 h con `approve`, `approver` y `reason`.
4. `registrar_dictamen` mueve `champion` solo si el challenger es elegible y fue aprobado. Si no, conserva el alias y
   registra el motivo.

**Evidencia del ciclo sobre el lote alterado (7 de diciembre, H200, 11 min).** El disparo fue por calendario; el
*holdout* fue el lote 5 alterado, con entrenamiento hasta el 2019-10-19. Se registró v7 (run
`b4eccefc3fd8439cb1f98b3711446e64`) y `challenger` pasó de v6 a v7.

| Lote 5 alterado, k = 20, 508 eventos | Alertas | Aciertos | Costo por 1.000 SSD-mes |
|---|---:|---:|---:|
| Champion v5, presupuesto de CV | 41 | 0 | 631,72 |
| Challenger v7, presupuesto de CV | 41 | 7 | 622,61 |
| Champion v5, umbral servido | 308 | 16 | 627,44 |
| No actuar | 0 | 0 | 629,18 |

La mejora fue 9,10 frente a un margen de 64,48: **v7 no es elegible** y el champion sigue en v5. En el video, el flujo de
revisión en Kestra recalcula esta comparación y se detiene en la pausa. El dictamen se registra como rechazo y `/modelo`
sigue sirviendo v5. Dos límites:

- El entrenamiento se lanzó a mano en el H200 y no desde Kestra con el ejecutor SSH. El flujo de revisión que usa el
  video (`revision_reentrenamiento`) es un flujo de demo: recalcula la comparación archivada, sin reentrenar, y su
  equivalente de producción es `reentrenamiento.yml`. Ambos están versionados en `src/main/kestra/flows/`.
- Con un perfil de CV compartido, el margen es la desviación del costo del champion entre pliegues. Ni 41 aciertos en
  41 alertas habrían mejorado más de 53,32, así que ningún reentrenamiento de esta configuración podía ser elegible. La
  regla no se cambió después de ver el resultado; su revisión queda pendiente.

**Rollback.** `registry.cli rollback` vuelve a la versión anterior registrada en un diario de transiciones (no a
`versión − 1`) y verifica la lectura en MLflow. La demostración 5 → 6 → 5 se hizo primero con un alias aislado y la misma
imagen: `/modelo` y una predicción cambiaron de versión sin reconstruir nada. En Snowflake, `CLASIFICACIONES` muestra los
tres UUID con versiones 5/6/5. En el video se repite con el alias `champion` real.

**Por qué el código se despliega solo y el modelo no.** Un cambio de código se valida en CI con pruebas deterministas
antes de publicarse. Un modelo nuevo solo se puede juzgar con etiquetas que llegan 30 días después, con un margen ruidoso
(4 pliegues) y con costos relativos que el negocio no ha confirmado. Una promoción equivocada genera tickets y
migraciones reales, así que la firma de SRE es parte del control.

# 7. Simulación, monitoreo y alertas

**Lotes.** No hay datos posteriores al corte con etiquetas completas: diciembre de 2019 tiene 96 % de targets nulos. Se
reprodujo la prueba de noviembre con una cohorte de 2.048 SSD elegida por hash del disco, sin mirar etiquetas. Son 50.204
SSD-día por escenario en **ocho lotes consecutivos** balanceados por fechas observadas (5.787–7.674 filas; la fuente no tiene
datos del 9 al 12 de noviembre). Cada lote se puntúa con el reloj al final de su período y sus etiquetas se liberan en
fin + 30 días (`SIMULACION_LOTES.available_on`). Snowflake registró **0 evaluaciones prematuras**. Las métricas por evento
usan el prefijo maduro acumulado, para no cortar episodios de 30 días.

**Evidencia en el repositorio.** Las 100.408 predicciones de ambos escenarios se entregan en
`docs/predicciones.csv.gz`, comprimidas con gzip (51,68 MB en lugar de 1,15 GB). Para recuperar el CSV sin borrar el
archivo comprimido, ejecute `gzip -dk docs/predicciones.csv.gz` desde la carpeta del PSet 4. Los 16 reportes de
monitoreo y las 1.531 alertas se entregan sin comprimir en `docs/monitoreo.csv` y `docs/alertas.csv`.

**Alteración exacta.** En el escenario `drift` se sumaron **+365,0 días a `DAYS_SINCE_FIRST_SEEN` en el 100 % de las
5.823 filas del lote 5**, la feature de mayor \|SHAP\|. La comparación pareada de entradas auditadas confirmó 0 cambios en
las otras 418 features y en los otros lotes.

| Alerta (`config/monitoreo/alertas.yml`) | Umbral | Ventana | Severidad | Receptor | Acción |
|---|---|---|---|---|---|
| PSI de edad, ajustado por días de calendario | > 0,25 (0,10 advertencia) | 1 lote | Alta | Equipo de datos | Revisar la fuente; candidata a evaluar reentrenamiento |
| PSI de features de sensor (incluye `MEAN_SHIFT`) | > 0,25 | 1 lote | Alta | Equipo de datos | Revisar la fuente; no reentrena sin calibración validada |
| PSI de cobertura (`COUNT`, `VALID`) | > 0,25 | 1 lote | Alta, `calidad_datos` | Equipo de datos | Revisar la OBT; nunca reentrena |
| PSI de contadores acumulados (R_9, R_173, R_12 y medias) | > 0,25 | 1 lote | Baja | Equipo de datos | Vigilar su tasa (`MEAN_SHIFT`) |
| Costo servido mayor que no actuar | ≥ 20 eventos | 2 prefijos maduros | Alta | Equipo de modelo | Evaluar el disparador de reentrenamiento |

KS respalda las numéricas y no decide la alerta. La firma no tiene categóricas, así que chi-cuadrado no aplica.

![Lote por lote. Izquierda: features con PSI > 0,25 frente a la referencia de entrenamiento. Derecha: PSI de edad ajustado por calendario, que decide la alerta de edad.](figuras/monitoreo_lotes.png){width=96%}

**Resultado y diagnóstico.**

- **Edad.** Contra la referencia original, la edad ya tenía PSI ≈ 2,9 en los ocho lotes limpios: el parque envejeció
  y el 63 % de las edades de noviembre superan el máximo de la referencia. Por eso la alerta de edad decide con
  `edad − días desde 2018-01-01`, calibrado en 46 bloques de enero a junio de 2019 y validado en 16 bloques de
  agosto–septiembre (PSI 0,010–0,048). Con esa regla, los lotes limpios dan 0,060–0,064 y **solo el lote 5 alterado
  alerta (0,685)**. La ejecución Kestra `51Nr78fK2jc4Itr8rOeZtF` del lote 5 dejó esa alerta en `MONITOREO`.
- **Falsas alarmas.** El requisito de que los lotes limpios no alerten **no se cumple** para las otras 418 features:
  29–95 features superan 0,25 en cada lote limpio, sin calibración. Las explicaciones son el hueco real del 9 al 12 de
  noviembre (las features de cobertura cambian en ambos escenarios) y los contadores acumulados, que crecen con el uso
  (R_9 sube ≈ 24 h por día en el 100 % de los discos pareados). La política por grupo convierte esos casos en alertas de
  calidad o en advertencias. Quedan `R_9_MEAN_SHIFT_7D/14D` en los lotes limpios 3–8, explicados por el mismo hueco. El
  ajuste propuesto es suprimir un `MEAN_SHIFT` cuando su `COUNT` de la misma ventana alerta, no subir el umbral global:
  silenciar todos los lotes limpios exigiría un umbral ≥ 10,97, que también ocultaría la alteración.
- **Tipo de deriva.** Deriva de datos con impacto no demostrado. El costo del lote 5 es idéntico en los dos escenarios
  (sección 9) y la referencia de CV no es comparable (media − 2·desv < 0). Con 8–10 eventos por prefijo no hay soporte
  para declarar deriva conceptual.

**Tablero.** Grafana (`PSet 4 · Batch monitoring`, 21 paneles) muestra por lote y escenario la latencia p50/p95, los
errores 4xx/5xx, el volumen, la distribución de scores, la tasa de cada decisión, PR-AUC y costo maduros, los faltantes,
el PSI y el KS. Las alertas se marcan como anotaciones desde un historial que no notifica dos veces la misma alerta.

# 8. Ética y retirada

**Subgrupos por edad** (cortes de 221 y 468 días = deciles 4 y 8 del entrenamiento), en la muestra fija de 32 SSD:

| Edad | SSD-días | Eventos | Tasa de alerta | Desempeño por evento |
|---|---:|---:|---:|---|
| ≤ 221 días | 49 | 1 | 0 % | Soporte insuficiente |
| 222–468 días | 70 | 1 | 0 % | Soporte insuficiente |
| > 468 días | 543 | 14 | 2,39 % | Soporte insuficiente |

El modelo solo alerta en discos viejos, coherente con que la edad domina el SHAP. Para el negocio es aceptable, porque
allí se concentran las fallas. Para los usuarios de discos jóvenes no se puede afirmar que lo sea: con 1 evento por grupo
no hay evidencia para aceptar la diferencia, y una falla joven seguiría llegando sin aviso. Por eso la revisión por grupo
de edad es condición para ampliar el uso. La auditoría sobre la cohorte completa en Snowflake queda pendiente.

**Quién paga cada error.** Una **falsa alerta** la paga el equipo SRE (tiempo de diagnóstico, migración o repuesto
innecesarios) y puede degradar la latencia durante la migración. Una **falla omitida** la pagan los clientes (servicio
degradado, riesgo si falla un segundo disco del arreglo), SRE (trabajo de emergencia) y la organización (penalidades de
SLA). Con 11,9 % de precisión y 4,2 % de recall, el segundo error domina: 948 de 990 fallas siguen llegando sin aviso.

**Criterios de retirada** (`src/res/config/retraining/etica.yml`):

| Métrica | Umbral | Ventana | Respuesta |
|---|---|---|---|
| Costo del modelo − costo de la regla | > 0 | 2 prefijos maduros, ≥ 20 eventos, después de reentrenar | SRE activa `FORCE_FALLBACK` (hoy respaldo dummy; regla R_198 pendiente de instalar) |
| Recall por evento | < 5 % | 3 prefijos maduros, ≥ 20 eventos | Revisar las fallas omitidas y el horizonte; no ampliar el piloto |
| Filas sin edad | > 5 % | 2 lotes, ≥ 500 filas | Detener el uso del score hasta recuperar la cobertura de la OBT |

Reemplazan el criterio del pitch (F0,5 mensual y 2K alertas), porque la operación es por lotes y F0,5 no es estable con
8–10 eventos. El recall de noviembre (4,2 %) ya está bajo el segundo umbral. Todavía no se cumplen tres prefijos con
soporte, pero es la razón principal de la recomendación.

**Interruptor de respaldo.** Con `FORCE_FALLBACK=true` la API usa la línea base en lugar del modelo, sin reconstruir la
imagen. `/salud`, `/modelo` y cada predicción indican `fallback: true` y el nombre del respaldo. La regla exportable es
`regla_R_198`: CDF empírica de R_198 ajustada al histórico y umbral por su presupuesto de CV (3,46 alertas por 1.000
SSD-mes), y se exporta con `python -m retraining.respaldo`. **Hoy no está instalada**: el respaldo activo es el dummy del
PSet #3 (`pset3-dummy-prior`), que emite cero alertas, y es lo que muestra la escena 7 del video, no la regla R_198. El
siguiente paso es exportar `regla_R_198` y montarla en `FALLBACK_EXPORTED_DIR`; la API la prefiere al dummy en cuanto
encuentra su `fallback.json`.

**Supervisión humana.** Se mantiene el juicio del PSet #1 con dos cambios. La alerta pasa a ser un ticket de diagnóstico:
SRE confirma con evidencia propia antes de migrar, porque solo 1 de cada 8 alertas acierta. Se agregan la revisión semanal
de fallas omitidas y del volumen por edad, y la firma humana de cada promoción.

\needspace{14\baselineskip}

# 9. Resultado de negocio

**Lote por lote** (cohorte de 2.048 SSD, escenario alterado, k = 20; costo del prefijo maduro acumulado). En el lote 5
se evaluó v7: mejora 9,10 frente a un margen de 64,48, rechazado. El lote 8 cumple el disparo por calendario.

| Lote | Fechas | Eventos | Alertas / aciertos | Champion v5 | Regla R_198 | No actuar | Reentren. |
|---|---|---:|---:|---:|---:|---:|---|
| 1 | 1–4 nov | 8 | 3 / 0 | 673,00 | 660,61 | 660,61 | — |
| 2 | 5–8 nov | 8 | 3 / 0 | 331,39 | 325,29 | 325,29 | — |
| 3 | 9–15 nov | 8 | 3 / 0 | 239,54 | 235,13 | 235,13 | — |
| 4 | 16–18 nov | 8 | 3 / 0 | 188,05 | 184,59 | 184,59 | — |
| 5 | 19–21 nov | 8 | 3 / 0 | 155,43 | 152,56 | 152,56 | v7 rechazado |
| 6 | 22–24 nov | 8 | 3 / 0 | 132,48 | 130,05 | 130,05 | — |
| 7 | 25–27 nov | 10 | 3 / 0 | 143,65 | 141,53 | 141,53 | — |
| 8 | 28–30 nov | 10 | 3 / 0 | 126,77 | 124,89 | 124,89 | Calendario |

![Costo a k = 20 por lote: prefijo acumulado e incremento de cada lote. La línea naranja marca el reentrenamiento evaluado en el lote 5; como se rechazó, la serie servida no cambia.](figuras/negocio_lotes.png){width=96%}

En la operación simulada el champion emitió 3 alertas y ninguna acertó. Al lote 8 cuesta **1,87 más que no actuar** por
1.000 SSD-mes, es decir, 3 revisiones pagadas sin evitar emergencias. La regla R_198 se evaluó sobre los mismos lotes y
eventos (`docs/evidencia/regla_r198_lotes/`): con su presupuesto de CV (3,46 alertas por 1.000 SSD-mes, ≈ 5,5 en esta
cohorte) **no emite ninguna alerta**, porque los únicos 7 discos con `R_198 > 0` empatan en el mismo puntaje y alertar a
uno obliga a alertar a los 7. Su costo coincide con no actuar en los 8 lotes, así que el champion también pierde contra la
línea base. Como sensibilidad, si la regla alertara a esos 7 discos acertaría 1 de 10 eventos y costaría 116,15 al lote 8,
por debajo de ambos; con 10 eventos no es evidencia de que la regla sea mejor. El reentrenamiento no cambió la serie,
porque se rechazó.

\needspace{10\baselineskip}
**Mes completo de prueba (noviembre de 2019, ≈142.000 SSD, 990 fallas, presupuestos de la CV):**

| k = 20 | Champion | Regla R_198 | No actuar |
|---|---:|---:|---:|
| Fallas anticipadas (reemplazo programado) | 42 | 18 | 0 |
| Fallas sin aviso | 948 | 972 | 990 |
| Revisiones de discos sanos | 312 | 212 | 0 |
| Costo por 1.000 SSD-mes | **135,58** | 138,26 | 139,30 |

![Ahorro en la prueba frente a no actuar, según k.](figuras/05_ahorro_vs_k.png){width=50%}

**¿Valió la pena actuar según la predicción?** Todavía no. En la prueba completa el champion evita 24 emergencias a cambio
de 100 revisiones (≈ 4 revisiones por emergencia evitada) y ahorra 1,9 % frente a la regla y 2,7 % frente a no actuar.
Solo es la opción más barata si una emergencia cuesta entre 12 y 26 revisiones; desde k = 27 gana la regla. La única
prueba en operación no repitió esa ventaja, aunque con 8–10 eventos no tiene potencia para medir ahorro. Las cifras de
referencia del PSet 1 (memo: 71 % de precisión, 22 % de recall y F0,5 de 49 %; pitch: 49 %, 18 % y F0,5 agregado de 36 %,
Xu et al., DSN 2021) se reemplazan por las propias, por evento: 11,9 % de precisión, 4,2 % de recall y F0,5 ≈ 8,7 %.

# 10. Limitaciones y siguientes pasos

1. **Valor no demostrado.** La única ventaja medida (1,9 % frente a la regla) viene de un mes evaluado tres veces, en
   un modelo de SSD y con costos relativos supuestos. El replay tiene 8–10 eventos.
2. **Selectividad del monitoreo.** Solo la edad tiene calibración validada. Las otras 418 features alertan en lotes
   limpios; la política por grupo está implementada, pero falta volver a correr los 16 informes con ella.
3. **Ciclo de reentrenamiento incompleto en una sola ejecución.** El entrenamiento real se lanzó a mano. La regla de
   promoción, con perfil de CV compartido, no podía aprobar ningún challenger. El flujo de revisión del video es de demo
   (recalcula la comparación archivada); el de producción, `reentrenamiento.yml`, no se ha corrido de punta a punta.
4. **Protocolo.** Julio de 2019 entró al ajuste pese a ser embargo en el PSet #2. Ningún disco que falla en la prueba
   era nuevo, así que la generalización a discos no vistos no está evaluada.
5. **Integración.** MLflow de producción vive en el H200 (el del Compose arranca vacío). La imagen de Snowpark
   Connect debe existir antes del `up` (se construye una vez con `Dockerfile.pset2.snowpark`). La cadena
   `datos_end_to_end` se validó sin escribir en Snowflake; falta una corrida completa registrada. El trigger diario de Bronze está desactivado porque la fuente es un histórico cerrado. La trazabilidad predicción → Gold se
   cierra por fecha entre el manifiesto y `OBT_MC1_RUN_AUDIT` (`docs/evidencia/trazabilidad.md`). El interruptor de respaldo
   está probado, pero responde con el dummy del PSet #3: la regla R_198 no está exportada ni montada en la API. La regla R_198 se evaluó
   fuera del flujo de Kestra, con la caché del PSet 3 y la cohorte exacta de Snowflake; falta instalar su bundle para que
   `negocio.py` la calcule en vivo.

**Qué haríamos primero:**

1. Pedir a operaciones el costo real de una emergencia, porque decide si el sistema ahorra (k entre 12 y 26) o pierde.
2. Repetir la simulación con toda la flota de noviembre, para tener ≥ 20 eventos por lote y que la regla R_198 pueda operar dentro de su presupuesto.
3. Revisar la regla de promoción para que el margen pueda superarse, y fijarla antes del siguiente ciclo.
4. Instalar los umbrales PSI que pasaron validación y suprimir los `MEAN_SHIFT` afectados por cobertura.
5. Registrar `datos_obt_run_id` en el manifiesto para cerrar la trazabilidad sin depender de fechas.

# Anexos

- **A.** `docs/cambios.md`: observaciones docentes de los PSets #1 a #3, decisiones que cambiaron y registro de integración.
- **B.** Memo del PSet #1 y pitch (`docs/historial/PSet1_*`).
- **C.** Memo del PSet #2 (`docs/historial/PSet2_memo_Arellano_Guaman_Perla_Teran.pdf`).
- **D.** Memo del PSet #3 (`docs/historial/PSet3_memo_Arellano_Guaman_Perla_Teran.pdf`).
