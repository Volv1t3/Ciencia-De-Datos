# Monitoreo del modelo de fallas SSD

Ejercicio 3 de la Semana 13, Sesión 2, con la sección **Deriva** de la Semana 14, Sesión 1. Resume qué se vigila, de dónde sale y con qué umbral alerta. La implementación y sus límites están en [monitoreo por lote](evidencia/monitoreo.md), [calibración PSI](evidencia/calibracion_psi.md) y [operación](03_operacion.md).

## Cuándo se conoce la verdad

El target es `TARGET_30D`: si el SSD falla en los 30 días siguientes. Una predicción del día *d* se puede juzgar recién el día *d* + 30, y la simulación libera los targets de un lote a `fin del lote + 30 días`. Mientras tanto se vigilan las métricas de sistema, la calidad de las entradas, la deriva y la tasa de alertas, que se conocen el mismo día.

## Qué se vigila

| Métrica | Tipo | De dónde sale | Cuándo se conoce | Umbral de alerta |
|---|---|---|---|---|
| Solicitudes por ruta y código (`pset4_http_requests_total`) | Sistema | Middleware `api/metrics/http.py`, en `/metrics` (Prometheus) | En el momento | Revisión si aparecen 5xx (503 = modelo o auditoría no disponible) |
| Errores de validación (422) | Sistema / calidad | El mismo contador, `status="422"`; detalle por campo en `api/metrics/quality.py` | En el momento | Revisión si suben respecto al volumen del lote |
| Latencia p50 / p95 (`pset4_http_request_duration_seconds`) | Sistema | Histograma del middleware; Grafana calcula los percentiles | En el momento | Sin umbral fijo: el patrón es batch diario y no hay SLA de latencia acordado |
| Disponibilidad del modelo (`/salud`, `recarga_fallida`) | Sistema | API | En el momento | `modelo_cargado=false` o recarga fallida |
| Faltantes, fuera de rango y desconocidos por feature | Calidad de datos | `monitoreo/deriva.py`, tabla `MONITOREO` | Al cerrar cada lote | Fracción de edad faltante > 5 % durante 2 lotes (≥500 filas) |
| PSI por feature | Deriva de datos | `monitoreo/deriva.py` y `psi_policy.py`, bins fijados en entrenamiento | Al cerrar cada lote | Advertencia 0,10 y alerta 0,25. Solo la edad tiene umbral validado (ver **Deriva**) |
| Tasa de alertas del modelo | Modelo (indirecta) | Decisiones auditadas en `CLASIFICACIONES` | Al cerrar cada lote | Sin umbral automático; se compara con el presupuesto de CV (2,55 alertas por 1.000 SSD-mes) |
| PR-AUC, precisión y recall por evento | Modelo | `simulacion/metrics.py` con las funciones del PSet 3, prefijo maduro acumulado | Lote + 30 días | Recall < 5 % en 3 prefijos maduros (≥20 eventos); PR-AUC bajo el límite de CV comparable |
| Costo por 1.000 SSD-mes (k=20) contra regla y no actuar | Modelo / negocio | `retraining/negocio.py`, misma población y umbral | Lote + 30 días | Costo servido mayor que el de no actuar en 2 prefijos maduros (≥20 eventos) |

Cada alerta queda en el registro durable de alertas con su acción y receptor (`equipo_datos_modelo`), y Grafana la muestra como anotación. Las alertas no se renotifican (`notification_policy: never_renotify`).

## Registro de predicciones

La API escribe cada predicción en un JSONL durable (`src/res/operational/transactions/pending/`) antes de responder: identificador, versión, run, umbral, entradas, salida, latencia y contexto de correlación. Si no puede escribir, responde 503: no hay predicción sin auditoría. Kestra ingiere esos archivos a Snowflake (`PREDICCIONES` y `CLASIFICACIONES`), y la vista `AUDITORIA_CLASIFICACIONES` une entrada y salida de cada decisión. Para unir con la verdad se usan el SSD y la fecha de observación, que viajan en el contexto auditado y nunca como features.

Pruebas en `tests/test_audit.py` y `tests/test_api.py`: la predicción queda registrada con su identificador y su run (`test_api_publishes_transaction_without_warehouse_imports`), la API se niega a responder si no puede registrar (`test_api_refuses_success_if_disk_cannot_record`), y `/metrics` separa la entrada inválida (422) del fallo del servicio (503) (`test_metrics_separate_validation_from_server_errors`). Usan `tmp_path`.

## Deriva

### La simulación

Se simularon ocho lotes de noviembre de 2019 sobre una cohorte de 2.048 SSD, con dos escenarios pareados: `clean`, sin cambios, y `drift`, que en el lote 5 suma exactamente 365 días a `DAYS_SINCE_FIRST_SEEN` (deriva de datos). Las otras 418 features, los SSD, las fechas y las etiquetas son idénticos. Para la deriva conceptual se usa el reentrenamiento sobre el lote 5 y la comparación económica por prefijos maduros. Detalle en [simulación de producción](evidencia/simulacion_produccion.md).

| Escenario | PSI de edad contra entrenamiento | PSI residual de edad (decide) |
|---|---:|---:|
| Ventanas normales (16 bloques de validación, ago–sep 2019) | — | 0,010 a 0,048 |
| Lote 5 clean | 2,972 | 0,063 |
| Lote 5 con edad +365 días (deriva de datos) | 6,827 | 0,685 |

El efecto en el desempeño se midió en el reentrenamiento, con el lote 5 alterado como holdout (508 eventos, k=20): el champion servido costó 627,44 por 1.000 SSD-mes, contra 629,18 de no actuar, y el challenger v7, 622,61. No hay una corrida del mismo holdout sin la alteración, así que esa diferencia no se puede atribuir a la deriva: el modelo ya ahorraba poco frente a no actuar.

El PSI de la edad contra el entrenamiento alerta incluso en el escenario limpio: la flota envejeció y el 63 % de las edades de noviembre supera el máximo de la referencia. Por eso la alerta usa la **edad residual** (`DAYS_SINCE_FIRST_SEEN − días desde 2018-01-01`), que quita el paso del calendario y deja solo los cambios de cohorte.

### El umbral elegido

**0,25 sobre el PSI residual de la edad**, con advertencia en 0,10. En las 16 ventanas normales de validación el máximo fue 0,048, así que no hay falsas alarmas; el escenario alterado da 0,685, casi tres veces el umbral. El umbral se congeló antes de mirar noviembre y no se ajustó después.

Las otras 418 features mantienen los pisos convencionales 0,10 y 0,25 sin calibrar, y por política no pueden pedir reentrenamiento:

- Los contadores acumulados (`R_9`, `R_173`, `R_12`) crecen con el tiempo; su nivel alto es una advertencia, y su tasa de cambio sí sigue la política normal.
- Las features de cobertura (`_COUNT_`, `_VALID_`) alertan como calidad de datos, no como deriva.

### Qué no detecta la alerta

- **Deriva conceptual.** Si cambia la relación entre telemetría y falla (otro firmware o carga de trabajo) con las mismas entradas, el PSI no se mueve. Se ve recién con el costo y el recall por evento, 30 días después y con ≥20 eventos.
- **Cambios en las 418 features sin calibrar**, salvo como advertencia: su umbral global no superó la validación.
- **Cambios dentro de un grupo pequeño**, como los SSD más jóvenes, que se diluyen en el PSI de toda la flota.
