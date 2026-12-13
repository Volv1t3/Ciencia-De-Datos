# Registro de cambios

El PDF del PSet #4 (§10.4 y §10.5) pide registrar aquí cada observación recibida en los PSets #1 a #3, qué se cambió
y en qué archivo, y cada decisión de un PSet anterior que cambió. Las rutas son relativas a `pset_4/`.

## 1. Observaciones docentes de los PSets #1 a #3

- **PSet #1:** se recibieron cinco observaciones sobre el memo y el pitch. La tabla registra cada una en su estado
  actual; los cambios de decisión respecto al pitch y al memo del PSet #1 están en la §2.

| Tema PSet #1 | Observación recibida (resumida) | Estado en el PSet #4 | Qué se cambió / qué falta | Archivo(s) |
|---|---|---|---|---|
| Acceso a datos | "Califican el acceso a datos como Alto aunque la descarga está pendiente" | **Cerrada** | Los tres ZIP de Tianchi se ingestaron en Bronze (SMART 2018, SMART 2019 y etiquetas de falla) | `docs/memo/memo.md` §3; `src/main/kestra/flows/bronze_ingestion.yml` |
| Métricas por evento | "Falta cerrar cómo se calcularán las métricas por evento" | **Cerrada** | Episodios de 30 días repetibles; un acierto cuenta si la falla llega 7–30 días después de la alerta; PR-AUC y F0,5 por evento | `src/main/python/training/src/pipeline.py`; `docs/memo/memo.md` §1 y §4 |
| Falsas alertas | "Qué ocurrirá tras una falsa alerta" | **Cerrada** | La alerta es un ticket de diagnóstico; SRE confirma antes de migrar y revisa cada semana una muestra de falsas alertas | `docs/memo/memo.md` §1 (juicio humano) y §8 |
| Costos y patrocinador | "No incluye costos reales ni un patrocinador que valide K y k" | **Abierta** | k = 20 sigue siendo un supuesto; se reporta la sensibilidad k ∈ [1, 50]. Validarlo con un patrocinador es el primer siguiente paso | `docs/memo/memo.md` §9 y §10 |
| Pitch | "Solo 1 habló en el pitch" | No aplica al PSet #4 | La presentación del PSet #4 se entrega en PDF, sin exposición oral | `docs/PSet4_presentacion_Arellano_Guaman_Perla_Teran.pdf` |
- **PSet #3:** todavía no está calificado (al 13-12-2026). Esta sección se completa cuando llegue la calificación.
- **PSet #2:** se recibieron observaciones por rúbrica. La tabla registra cada una en su estado actual. **Abierta**
  significa que el PSet #4 todavía no la corrige; no se registra un cambio que no se hizo.

| Criterio PSet #2 (nota) | Observación recibida (texto original, resumido) | Estado en el PSet #4 | Qué se cambió / qué falta | Archivo(s) |
|---|---|---|---|---|
| Kestra, ingesta y orquestación (9/15) | "El PSet pide una ingesta sin cargas manuales, un trigger con frecuencia y orquestación. Tienen ZIP que se descargan y se dejan a mano en la landing zone, el flow solo tiene trigger manual y Kestra no encadena dbt ni Spark." | **Hecho.** Los flows nuevos del PSet #4 sí están orquestados: `predicciones_replay` tiene cron cada 5 min, `produccion_lotes` encadena `predicciones_replay` y `monitoreo` como subflows, y `reentrenamiento` se dispara por evento de `produccion_lotes` y por calendario (domingos 03:00). El flow `datos_end_to_end` encadena las tres ingestas Bronze (subflows), `dbt build` del proyecto completo y el job de la OBT; un fallo detiene las etapas siguientes. Los ZIP ya no se copian: Kestra los lee en solo lectura desde `pset_2/src/res/data/raw`. La ingesta Bronze sigue con trigger manual porque la fuente es un histórico cerrado sin endpoint de descarga. `bronze_ingestion.yml` tiene un `Schedule` diario a las 02:00 que carga el día anterior, desactivado (`disabled: true`) porque la fuente es un histórico cerrado; se activa con una fuente viva | Hecho: encadenamiento Bronze → dbt → OBT y trigger diario de Bronze listo para una fuente viva | `src/main/kestra/flows/datos_end_to_end.yml`, `bronze_ingestion.yml`, `predicciones_replay.yml`, `produccion_lotes.yml`, `reentrenamiento.yml`; `docs/06_demo_datos.md` |
| Calidad (20/20) | "La decisión de no imputar está bien justificada." | Sin cambios | Se mantiene la política de no imputar: la API acepta como `null` las mediciones que la OBT deja vacías y rechaza las entradas fuera del contrato en lugar de rellenarlas | `docs/historial/pset_2/03_calidad_de_datos.md`; `src/main/python/api/models/signature.py` |
| dbt (15/15) | "Silver es incremental con MERGE y tiene tests de partición sin pérdida." | Sin cambios | — | `src/main/dbt/ssd_failure_prediction/` |
| Star schema (14/15) | "Duplicar cada hecho en las versiones ALL y MC1 introduce redundancia que un filtro sobre la dimensión resolvería." | **Abierta** | Siguen los cuatro hechos `fct_smart_daily_{all,mc1}` y `fct_failure_event_{all,mc1}`. Las tablas MC1 alimentan la OBT del champion, así que cambiarlas a una vista filtrada por `DIM_SSD` obliga a reconstruir la OBT y a revisar su auditoría; se deja documentado como deuda en lugar de tocar el linaje del modelo en producción | `src/main/dbt/ssd_failure_prediction/models/gold/facts/` |
| Spark y OBT (13/15) | "La OBT se calcula con Snowpark Connect, por lo que el plan se ejecuta en Snowflake y no en el clúster de Spark de Compose." | **Abierta** | La OBT del champion (`OBT_MC1_RN`, 110.091.780 filas) es la construida en el PSet #2 con Snowpark Connect. Rehacerla en el clúster local cambiaría el snapshot con el que se entrenó y registró el modelo. Se declara como limitación en el memo final | `src/main/python/spark/jobs/build_mc1_obt.py`; servicio `snowpark-connect` de `docker-compose.yml` |
| Infraestructura (8/10) | "Hay que importar los flows manualmente y ejecutar las etapas por separado. Además, subieron la carpeta .idea al repo." | **Hecho** | `src/main/python/data_demo/manage.py run` valida e importa los flows por la API de Kestra y lanza la cadena completa con un solo comando; las etapas ya no se ejecutan por separado. Kestra no carga los flows solo al arrancar. `.idea/` se quitó del índice (8 archivos) y quedó en el `.gitignore` de la raíz Git | `src/main/python/data_demo/manage.py`, `docker-compose.yml`, `.gitignore` (raíz Git) |
| Documento (9/10) | "Varias figuras quedaron en el anexo, por lo que el cuerpo del doc depende de ellas." | Corregida en el memo del PSet #4 | Las figuras que sostienen el argumento (arquitectura, monitoreo lote por lote, negocio lote por lote, costo por k) van en el cuerpo; los anexos solo traen los memos anteriores y este registro | `docs/memo/memo.md`, `docs/PSet4_memo_Arellano_Guaman_Perla_Teran.pdf` |

## 2. Decisiones que cambiaron desde un PSet anterior

Cada fila compara lo que fijó el memo de un PSet anterior con lo que usa el proyecto final. Las tres últimas columnas
indican por qué cambió, dónde está la evidencia y qué archivos aplican la decisión vigente.

| Decisión | Antes | Ahora | Por qué | Evidencia | Archivos que la aplican |
|---|---|---|---|---|---|
| Conteo de episodios | PSet #1: un solo episodio de alerta por disco (primera fecha con p ≥ τ) | Episodios de 30 días que pueden repetirse; acierto si la falla llega 7–30 días después del inicio. La lectura de un episodio por disco queda como sensibilidad | EDA del PSet #3 (hallazgo 6): con la regla R_5 ≥ 40, 1.099 de los 3.024 discos que alertan llegan a fallar, pero solo 70 tienen su primera alerta 7–30 días antes; en los demás la primera alerta llega con una mediana de 204 días de anticipación, y con un solo episodio por disco se perdería la señal útil | `src/main/python/training/notebooks/01_eda.ipynb` §7; `docs/historial/PSet3_memo_*.pdf` §1 | `src/main/python/training/src/pipeline.py` (`curva_evento`, `metricas_evento`) |
| Umbral de decisión | PSet #1: τ* = 1/(1+k) elegido en validación | Presupuesto de alertas por 1.000 SSD-mes elegido con las predicciones OOF de la CV; en operación se busca el τ que emite ese presupuesto, sin etiquetas. La API aplica el `tau_operacion` registrado en la corrida del modelo | En el PSet #3, trasladar el τ de la CV al modelo final hizo que el champion casi no alertara y que el challenger emitiera 35.093 alertas con k = 50. El PSet #1 ya pedía comparar "al mismo presupuesto de alertas" | `src/main/python/training/notebooks/05_seleccion.ipynb` §2; `docs/historial/PSet3_memo_*.pdf` §3 | `src/main/python/training/src/pipeline.py` (`umbral_para_presupuesto`, `presupuestos_por_k`); `src/main/python/api/services/loader.py`; `docs/02_contrato_modelo.md` |
| Línea base de negocio | PSet #1: regla de umbral sobre "el mejor atributo SMART" | Regla sobre `R_198` (sectores no corregibles), elegida por PR-AUC por evento univariada en el entrenamiento. Se agregó el dummy (prior) como piso | El PSet #1 no podía fijar el atributo antes de la EDA | `src/main/python/training/docs/eda_decisiones.json` (`atributo_regla`) | `src/main/python/retraining/respaldo.py`; `src/res/config/retraining/etica.yml` |
| Variables del modelo | PSet #2: OBT RN con 841 columnas (valores crudos y normalizados) | Variante R: 419 features de entrada (valores crudos y sus ventanas temporales) | En el PSet #3, la versión normalizada (N) es constante en 13 de los 22 atributos y la cruda (R) gana a N en PR-AUC por evento en los 22 | `src/main/python/training/docs/eda_decisiones.json` (`variante`); `docs/historial/PSet3_memo_*.pdf` §1 | `src/main/python/training/src/pipeline.py` (`columnas_modelo`); firma de 419 features en `tests/fixtures/champion_signature.json` |
| Partición temporal | PSet #2: entrenamiento hasta el 2019-06-30, embargo en julio, validación agosto–septiembre, embargo en octubre, prueba en noviembre | CV temporal expansiva de 4 pliegues con 30 días de embargo dentro de enero 2018–septiembre 2019; embargo en octubre; prueba en noviembre. El modelo final se ajusta con todo hasta el 2019-09-30, julio incluido | La deriva del parque exige CV temporal en lugar de una sola validación. Consecuencia que se mantiene visible: julio deja de ser embargo y entra al ajuste final, así que junio y julio no sirven como prueba fuera de tiempo del champion | `docs/evidencia/cobertura_junio_julio_2019.md` | `src/main/python/training/src/pipeline.py` (`EmbargoTimeSeriesSplit`); `src/main/python/training/src/datos.py` (`FIN_ENTRENAMIENTO`) |
| Generalización a discos no vistos | PSet #1: reportar aparte el desempeño en discos no vistos | Se reporta, pero en la prueba de noviembre hay 0 discos con falla que no estuvieran en entrenamiento | Limitación de los datos, no una decisión del equipo; se declara como limitación | `src/main/python/training/notebooks/05_seleccion.ipynb` §4 | — |
| Respaldo de la API | PSet #3: solo baselines de evaluación | Respaldo servido: `regla_R_198` con su CDF y el presupuesto de su CV (3,46 alertas por 1.000 SSD-mes); el dummy `pset3-dummy-prior` queda si la regla no está instalada | El PSet #4 exige responder con la línea base si el modelo no carga, y el dummy emite cero alertas en el punto operativo | `docs/evidencia/etica_y_negocio.md` | `src/main/python/retraining/respaldo.py`; `src/main/python/api/services/fallback.py` |
| Supervisión humana | PSet #1: SRE confirma redundancia, criticidad y repuestos antes de intervenir, revisa una muestra semanal de falsas alertas y puede mover τ o retirar el sistema | Se mantiene y se agregan: dictamen humano en la pausa de 24 h antes de mover `@champion`, revisión de fallas omitidas y del volumen por grupo de edad, e interruptor `FORCE_FALLBACK` en manos de SRE | Con 11,9 % de precisión y 4,2 % de recall por evento en noviembre, cada alerta se trata como ticket de diagnóstico y no como orden de migración | `docs/evidencia/etica_y_negocio.md` | `src/main/kestra/flows/reentrenamiento.yml` (tarea `Pause`); `src/res/config/retraining/etica.yml` |

### Cambios respecto al pitch del PSet #1

El pitch está en `docs/historial/PSet1_pitch_Perla_Guaman_Teran_Arellano.pdf`. Además de las filas anteriores, cambiaron
tres compromisos del pitch:

| Compromiso del pitch | Ahora | Por qué | Archivos |
|---|---|---|---|
| Límite de capacidad K: se priorizan las unidades de mayor riesgo hasta K intervenciones definidas por operaciones | K se expresa como presupuesto de alertas por 1.000 SSD-mes y se fija con las predicciones OOF de la CV (ver fila "Umbral de decisión") | Un K absoluto depende del tamaño del parque; el presupuesto por 1.000 SSD-mes sigue siendo comparable cuando cambia el número de discos | `src/main/python/training/src/pipeline.py` (`presupuestos_por_k`); `src/main/python/api/services/loader.py` |
| Criterio de retirada: "se apaga y se vuelve a reglas si F0,5 mensual cae bajo el baseline dos meses seguidos, o si las alertas superan el doble de K" | Tres criterios por lote: costo mayor que la regla R_198 durante 2 lotes, recall por evento < 5 % durante 3 lotes, o más de 5 % de filas sin edad durante 2 lotes. Cada uno exige un mínimo de eventos o filas y tiene una respuesta asignada; la retirada se ejecuta con `FORCE_FALLBACK` | La simulación trabaja por lotes, no por meses. Con 8–10 eventos anticipables por lote, F0,5 no es estable; se pide un mínimo de 20 eventos y se compara costo contra la regla, que es lo que decide el negocio | `src/res/config/retraining/etica.yml` (`retirada`); `src/main/python/api/services/fallback.py` |
| Fuera de alcance: "infraestructura de producción y reentrenamiento automático" | El PSet #4 los incluye: API, monitoreo y un flujo de reentrenamiento que se dispara solo, pero no promueve sin dictamen humano en una pausa de 24 h | Lo exige el PSet #4. La promoción automática sigue fuera de alcance | `src/main/kestra/flows/reentrenamiento.yml` |

Sin cambios desde el PSet #1: unidad (SSD-día del modelo MC1), target (`TARGET_30D`), horizonte (30 días con
seguimiento completo), anticipación mínima (7 días), métricas técnicas (PR-AUC por evento para seleccionar, F0,5 por
evento para operar) y métrica de negocio (costo por 1.000 SSD-mes con C_FP = 1 y C_FN = k, k ∈ [1, 50]).

## 3. Registro de integración del PSet #4

| Origen | Cambio | Archivos | Validación / pendiente |
|---|---|---|---|
| Solicitud del equipo 2026-12-02 | Estructura src/main por tecnología y src/res como PSet 2 | README, árbol local | Matriz cubre las 12 páginas |
| Integración PSet 2 | Copiar ingesta, dbt, Spark jobs/lib y configuraciones; excluir secretos/logs/datasets | src/main, src/res | Inventario y hashes en requisitos/importaciones.json |
| Integración PSet 3 | Conservar paquete src, notebooks, tests, locks y evidencia dentro de training | src/main/python/training | Copia inicial sin cambiar lógica |
| Compatibilidad | MLflow servidor/cliente Spark 3.1.1; almacenamiento local separado de PSet 2 | Compose, config/spark/requirements.txt | Build/runtime pendientes |
| Observabilidad | Base FastAPI, Prometheus y Grafana, puertos separados de PSet 2/3 | API, Compose, provisioning | No equivale a inferencia o monitoreo por lote |
| Documento vs solicitud | Equivalencia proyecto_final y carpeta pset_4; recursos bajo src/res | docs/01_requisitos.md | Mantener equivalencia al empaquetar entrega |

Pendiente recibir/localizar observaciones docentes PSet 1–3 y memo/pitch PSet 1.
No se inventan correcciones ni se cambian target, horizonte, métricas o umbral.
El logger histórico incorpora `fase=reentrenamiento` y reutiliza la firma registrada del champion.
Los scripts H200 heredados son referencias históricas; sus rutas/servicios aún deben adaptarse.

2026-12-02: registro decisional live. Se aprovisionaron PREDICCIONES/CLASIFICACIONES y la vista AUDITORIA_CLASIFICACIONES; se preservó deduplicación por hash y se añadió historial por UUID. Worker transaccional, tests de rollback, linaje del snapshot y rebuild del API verificados mediante una petición HTTP real y lectura Snowflake. Evidencia: docs/evidencia/registro_clasificaciones.md.

2026-12-02: separación solicitada: API sin Snowflake/credenciales/uploader, transacciones host en src/res/operational/transactions, runtime de ingesta exclusivo de Kestra con DDL previo y deduplicación, archivo de confirmados y logs MDC persistidos para ambos servicios. Se corrigió también el ciclo periódico de recarga del modelo al eliminar inicialización duplicada del uploader antiguo. Ver docs/evidencia/separacion_api_kestra.md.

2026-12-02: CI en raíz Git .github/workflows/pset4-ci.yml (push/PR/manual), grupo pset4-ci, Python 3.12, builds API/ingesta sin cache, suite completa host y Docker sin red, fixtures locales y reportes JUnit. La capa de tests enlaza el baseline incluido en la imagen productiva. Validación: docs/evidencia/pset4_ci.md.


| Hallazgo incorporado en §§7–9 | Cambio y ubicación |
|---|---|
| Diferencia entre el umbral servido y el umbral calibrado por ventana | `registry/transitions.py`: guarda igualdad de τ para challenger, procedencia y presupuesto para ambos. Reporta costo servido del champion |
| Poco soporte de desempeño en el replay | `src/main/python/retraining/politica.py`: 20 eventos, racha de 2 y calendario de 8. Se registra la decisión real por lote |
| Respaldo histórico constante frente a la regla de negocio | `src/main/python/retraining/respaldo.py`: exporta CDF R_198 y calibra con el presupuesto de CV. API declara la variante activa |
| PSet 1 · precaución antes de intervenir | `docs/evidencia/etica_y_negocio.md`: revisión de tickets, omisiones y diferencias por edad. Notebook 08 actualiza el escenario de costos |

2026-12-10: API de inferencia desplegada en el H200 junto al registro MLflow con `docker-compose.api.yml` (red del host, uvicorn solo en loopback, uid/gid de la cuenta, proyecto por usuario). Champion v5 servido sin respaldo; los 5 casos de regresión coinciden por túnel. Ver docs/evidencia/api_h200.md.
