# Matriz de requisitos y tareas

Fuente: las **12 páginas** de `requisitos/CD-PSet-4.pdf`. El PDF describe la entrega final;
el estado actual cubre implementación y evidencia, además de los pendientes de entrega. “Reservado” significa ubicación/contrato definido, no funcionalidad terminada.

| PDF | Requisito y criterio de aceptación | Ubicación / siguiente tarea | Estado |
|---|---|---|---|
| §1, p1 | Justificar batch/online por latencia, frecuencia, volumen/día, costo de información vieja y cuándo cambiar de patrón | `docs/03_operacion.md`; medir volumen real | Propuesta batch diaria |
| §2, p1–2 | FastAPI Docker en Compose junto con Kestra, Spark, MLflow | `src/main/python/api`, Dockerfile API, Compose | Implementado; Compose y carga en contenedor verificados |
| §2 | GET /salud con estado de carga; GET /modelo con nombre/versión/alias/run_id | `api/endpoints/status.py`, `services/loader.py` | Implementado y probado con champion v5 |
| §2 | POST /predecir: probabilidad, decisión/acción PSet 1, versión e id | `api/models/signature.py`, `models/prediction.py`, `services/inference.py` | Implementado; acción confirmada PSet 1 p1/3–4, revisión/migración con supervisión SRE |
| §2 | Firma MLflow, Pydantic tipos/rangos/categorías, 422 por campo | `models/signature.py`, fixture firma champion (419 floats) | Implementado: firma + conteos/flags/edad; vocabulario numérico {0,1}; sin categorías texto; rangos empíricos solo monitoreo |
| §2 | Carga models:/ssd-failure-modelo@champion; cambio sin reconstrucción | `services/loader.py`, `services/registry.py` | Implementado; carga real v5, swap probado con fixture |
| §2 | Umbral PSet 3, auditoría PREDICCIONES: id/time/input/output/version/latencia | `api/audit/transaction_log.py`, `kestra_ingestion/`, `predicciones_replay.yml` | API publica JSONL durable; Kestra crea tablas, deduplica e ingiere; logs MDC persistidos por servicio |
| §3, p2 | pytest contrato 200/422; métrica reproducida; >=2 pruebas negocio; fallback | `tests/` y `tests/fixtures/` | Contrato/negocio/fallback y auditoría probados; regresión real de probabilidades; PR-AUC del fixture etiquetado reproducida offline y registrada en experimento MLflow separado |
| §3 | Fixture save_model para CI sin MLflow; muestra fija y tolerancia justificada | `tests/fixtures/champion`, `src/res/models/fallback` | save_model real exportado; inferencia offline probada; fixture etiquetado extraído |
| §3 | pset4-ci.yml push/PR instala, construye y ejecuta pytest | raíz Git `.github/workflows/pset4-ci.yml` | Implementado: Python 3.12, builds limpios, pytest host y contenedor offline, JUnit |
| §4, p3 | Regla de promoción usa negocio y variación CV, misma ventana | `retraining/promocion.py`, `03_operacion.md` | Implementado, std económica pareada desde CSV CV, misma ventana/política y k explícito |
| §4 | Rollback alias, /modelo refleja cambio sin rebuild; linaje en cada fila | `registry/`, journal durable y evidencia live | Demostrado alias aislado 5→6→5 sin rebuild; linaje SQL verificado |
| §5, p3 | >=8 lotes sucesivos de datos posteriores o test cronológico | `simulacion/batches.py`, notebook 06, `produccion_lotes.yml` | Implementado, ocho períodos no vacíos con huecos conservados |
| §5 | Leer Snowflake, puntuar, guardar, unir targets solo al madurar | `simulacion/`, `SIMULACION_*`, `CLASIFICACIONES` | Implementado, unión de targets con gate de madurez de 30 días |
| §5 | >=1 lote deriva inducida con alteración exacta documentada | manifiesto de lote + notebook 06 | Implementado, edad +365 días solo en lote 5, notebook ejecutado |
| §6.1, p3–4 | Latencia p50/p95, errores 4xx/5xx, volumen | API → Prometheus → Grafana | Implementado, HTTP y tablero por lote |
| §6.1 | Distribución scores, tasas decisiones, técnica y negocio por lote maduro | MONITOREO, exportador, Grafana | Implementado, métricas maduras y costo por k |
| §6.1 | Faltantes/feature, fuera de rango, categorías desconocidas | monitor de calidad y contadores API | Implementado, categorías N/A en firma numérica |
| §6.2, p4 | PSI por feature; KS numéricas y chi² categóricas; decidir por PSI | `monitoreo/deriva.py`, referencia de train | PSI individual, KS/chi² y warning/alta; edad calendarizada validada, resto de calibración pendiente |
| §6.2 | Desempeño vs media/std CV; completar matriz diagnóstico/acción | `monitoreo/assessment.py`, `03_operacion.md` | Matriz implementada, adaptador de prefijos OOF y percentil implementado, calibración real pendiente de Parquet H200 |
| §6.3 | Alertas: métrica, umbral, ventana, severidad, receptor, acción | `config/monitoreo/alertas.yml` | Implementado: MDC, identidad durable, never_renotify y warning/alta por feature; edad calibrada, selectividad global pendiente |
| §6.3 | monitoreo.yml después de cada lote, MONITOREO + log/correo/Slack | Kestra + Python, MONITOREO | Implementado, subflow por lote y refresh al madurar |
| §6.3 | Deriva inducida alerta; limpios no; documentar falsos positivos | notebook 07 + `docs/evidencia/monitoreo.md` | Edad separa clean/alterado tras calibración parcial; selectividad global aún no cumple por otras features y cobertura |
| §6.4 | Dashboard sistema/modelo/deriva por lote, alertas y reentrenamientos | `grafana/dashboards/batch-monitoring.json` | Implementado: 21 paneles, PSI raw/decisión y tiers warning/alta, filtro CV, marcadores de eventos durables y productor para entrenamientos reales; entrenamiento §7 pendiente |
| §7.1, p5 | Trigger por desempeño N lotes o calendario; no solo covariate drift; targets maduros | `retraining/`, política y Kestra | Reservado |
| §7.2 | Ventana justificada, misma preparación/hyperparams sin tuning | reutilizar `training/src/pipeline.py` | Código heredado; adaptar logger |
| §7.2 | fase=reentrenamiento/motivo, versión challenger, holdout más reciente nunca visto | `retraining/`, MLflow | Reservado |
| §7.2 | Regla → pausa humana → aprobar/rechazar con motivo → alias | `reentrenamiento.yml` | Plantilla, sin promociones |
| §7.3 | cd.yml tras CI verde/merge main, GHCR tag SHA, Compose usa imagen | `API_IMAGE`, workflow raíz Git futuro | Variable disponible |
| §7.4, p6 | Evidencia alerta → train → challenger → comparación → decisión, incluso rechazo | `docs/evidencia/` | Pendiente |
| §8, p6 | >=1 subgrupo, métrica técnica y tasas; aceptabilidad, costo FP/FN | monitor por edad SSD + memo | Propuesta |
| §8 | >=3 criterios observables de retirada con métrica/umbral/respuesta | `03_operacion.md`, política | Propuesta |
| §8 | Interruptor fallback y demostración; revisar supervisión humana PSet 1 | `FORCE_FALLBACK`, pruebas/video | Implementado y probado offline; demostración operacional/video pendiente |
| §9, p6 | Negocio por lote vs regla/no actuar, efecto de train; responder si valió la pena | notebook 07, exportaciones y memo | Pendiente resultados |
| §10, p7 | Proyecto único, Compose único, README fuente→retrain | directorio actual, Compose, README | Organización inicial |
| §10 | Correcciones PSet 1–3, decisiones coherentes, predicción→Gold, pitch actualizado | `docs/cambios.md`, linaje y presentación | Registro iniciado |
| §11, p7–8 | 10–12 slides, problema/decisión/valor/riesgos/recomendación, diagrama simple | `docs/presentacion/` | Reservado |
| p8 | Video <=7 min con infraestructura, ingesta/OBT, API, rollback, deriva, pausa, fallback | `docs/evidencia/`, enlace en memo | Reservado |
| p8–9 | Memo <=12 páginas sin anexos, 10 secciones de decisiones/evidencia | `docs/memo/`, checklist entrega | Reservado |
| p9–11 | Estructura repositorio, historial memos/pitch, notebooks con salidas | equivalencias abajo; histórico PSet 1–3 copiado | Memo PSet 1 presente; pitch pendiente |
| p11 | CSV predicciones/monitoreo/alertas/corridas/reentrenamientos | `docs/`; exportar desde fuentes reales | No se crean CSV falsos |
| p12 | Rúbrica completa, nombres PDF y entregables | `docs/04_entrega.md` | Checklist |

## Equivalencia con la estructura sugerida en el PDF

| PDF | Estructura solicitada por el equipo |
|---|---|
| proyecto_final/ | pset_4/ (renombrar/empaquetar al entregar si se exige literalmente) |
| .env.example | src/res/env/.env.example |
| kestra/ | src/main/kestra/flows/ |
| dbt/ | src/main/dbt/ |
| spark/ | src/main/python/spark/ |
| src/datos.py, src/pipeline.py | src/main/python/training/src/ |
| src/reentrenar.py | src/main/python/retraining/reentrenar.py (pendiente) |
| notebooks/01–05 | src/main/python/training/notebooks/ (también 06_reproducir_champion) |
| notebooks/06_simulacion, 07_analisis | src/main/notebooks/ (06 y 07 presentes, ejecución final pendiente) |
| api/main.py, esquemas.py | src/main/python/api/ |
| api/Dockerfile | src/res/docker/custom-images/Dockerfile.pset4.api |
| monitoreo/ | src/main/python/monitoreo/ |
| tests/, docs/ | tests/, docs/ |
| .github/workflows/ | raíz Git real con pset4-ci.yml activo; CD pendiente, guía en src/main/github/workflows/ |

Las diferencias de ubicación son deliberadas por la solicitud del equipo. No confundir cumplimiento funcional con nombre de carpeta.
