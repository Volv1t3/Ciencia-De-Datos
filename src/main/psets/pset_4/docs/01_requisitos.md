o `predicciones_replay.yml` | API publica JSONL durable; Kestra crea tablas, deduplica e ingiere; logs MDC persistidos por servicio |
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
| §6.4 | Dashboard sistema/modelo/deriva por lote, alertas y reentrenamientos | `grafana/dashboards/batch-monitoring.json` | Implementado: 21 paneles, PSI raw/decisión y tiers warning/alta, filtro CV, marcadores de eventos durables y productor para entrenamientos reales; journal de entrenamiento probado offline |
| §7.1, p5 | Desempeño persistente o calendario con targets maduros | `retraining/politica.py`, `politica.yml` y Kestra | Hecho offline, en replay de 2.048 SSD solo dispara calendario al lote 8 |
| §7.2 | Ventana expansiva, mismo pipeline y parámetros del champion | `retraining/reentrenar.py`, ejecutores H200 y CPU | Hecho offline. Entrenar en H200 y probar CUDA→CPU |
| §7.2 | MLflow con motivo, alias challenger, holdout común y dictamen humano | Kestra, Registry y diario | Hecho offline, con aprobación, rechazo, gate y vencimiento probados. Falta ciclo real |
| §7.3 | Imagen API por SHA tras CI verde en rama por defecto | `cd.yml` y `API_IMAGE` | Hecho offline. Publicación tras merge pendiente |
| §7.4, p6 | Alerta → entrenamiento → challenger → comparación → decisión | `tests/test_retraining_cycle.py`, `docs/evidencia/reentrenamiento.md` | Ciclo offline sintético. Demostración con deriva real pendiente |
| §8, p6 | Subgrupos, aceptabilidad y costo del error | `retraining/etica.py`, `etica.yml` y memo PSet 1 | Fixture enriquecido y supervisión documentados. Auditoría Snowflake pendiente |
| §8 | Criterios observables e interruptor con regla PSet 3 | `etica.yml`, `retraining/respaldo.py`, `FORCE_FALLBACK` | Tres criterios y conmutación probados offline. Exportar regla real y demostrar |
| §9, p6 | Costo por lote, regla, no actuar y efecto de ajustes | `retraining/negocio.py` y notebook 08 | Ejecutado sobre evidencia versionada. Falta regla y efecto de un ajuste en replay vivo |
| §10, p7 | Proyecto único, Compose único, README fuente→retrain | directorio actual, Compose, README; [auditoría §10](evidencia/integracion_end_to_end.md) | Repositorio y README cumplen; Compose parcial: MLflow detrás de perfil y Snowpark Connect exige imagen previa |
| §10 | Correcciones PSet 1–3, decisiones coherentes, predicción→Gold, pitch actualizado | `docs/cambios.md`, [trazabilidad](evidencia/trazabilidad.md), presentación | Observaciones del PSet 2 registradas (3 abiertas; PSet 1 sin observaciones, PSet 3 sin calificar); decisiones y compromisos del pitch registrados; cifras del pitch a reemplazar identificadas; trazabilidad en 4 de 5 eslabones |
| §11, p7–8 | 10–12 slides, problema/decisión/valor/riesgos/recomendación, diagrama simple | `docs/presentacion/` | Reservado |
| p8 | Video <=7 min con infraestructura, ingesta/OBT, API, rollback, deriva, pausa, fallback | `docs/evidencia/`, enlace en memo | Video publicado: https://www.youtube.com/watch?v=TDwT9RTv42I; enlace en el memo |
| p8–9 | Memo <=12 páginas sin anexos, 10 secciones de decisiones/evidencia | `docs/memo/`, `docs/PSet4_memo_Arellano_Guaman_Perla_Teran.pdf` | Memo generado (9 páginas de cuerpo); falta la captura de CI |
| p9–11 | Estructura repositorio, historial memos/pitch, notebooks con salidas | equivalencias abajo; histórico PSet 1–3 copiado | Memos PSet 1–3 y pitch PSet 1 presentes |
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
| src/reentrenar.py | src/main/python/retraining/reentrenar.py |
| notebooks/01–05 | src/main/python/training/notebooks/ (también 06_reproducir_champion) |
| notebooks/06_simulacion, 07_analisis | src/main/notebooks/ (06 y 07 presentes, ejecución final pendiente) |
| api/main.py, esquemas.py | src/main/python/api/ |
| api/Dockerfile | src/res/docker/custom-images/Dockerfile.pset4.api |
| monitoreo/ | src/main/python/monitoreo/ |
| tests/, docs/ | tests/, docs/ |
| .github/workflows/ | raíz Git real con pset4-ci.yml y cd.yml, guía en src/main/github/workflows/ |

Las diferencias de ubicación son deliberadas por la solicitud del equipo. No confundir cumplimiento funcional con nombre de carpeta.
