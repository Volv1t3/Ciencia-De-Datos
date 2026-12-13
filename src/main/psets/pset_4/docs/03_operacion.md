# Diseño operativo propuesto

Este documento combina la arquitectura implementada y propuestas pendientes. El estado operativo vigente está en `docs/evidencia/`, en particular `calibracion_psi.md`, `diseno_eventos_monitoreo.md` y `promocion_y_rollback.md`. Los ejemplos de políticas futuras no son triggers activos.

## Patrón y separación de tecnologías

Propuesta: **batch diario** para telemetría SSD-día y revisión de mantenimiento con horizonte de 30 días.
FastAPI sigue siendo obligatoria y sirve inferencia individual o micro-lotes. Kestra controla lectura/escritura y reloj simulado;
Spark conserva construcción OBT; MLflow conserva versiones; Snowflake es historial de predicciones/monitoreo;
Prometheus almacena telemetría y Grafana la visualiza. Medir volumen diario real y SLA de disponibilidad antes de fijar capacidad.
Una predicción vieja puede retrasar reemplazos; justificar ese costo contra capacidad de mantenimiento.
Si la decisión pasa a ser inmediata ante telemetría continua, reconsiderar online y revisar latencia, features y costo de serving.

## Lotes y madurez

Implementado en `produccion_lotes.yml` y `simulacion/`, con ocho períodos de noviembre balanceados por fechas observadas. La API recibe solo las 419 features. SSD/fecha/lote/escenario viajan en metadata separada y se auditan en Snowflake mediante Kestra. La consulta de targets exige `end + 30 días`. Las métricas por evento usan el prefijo maduro acumulado para preservar episodios.

El escenario de deriva suma 365 días a `DAYS_SINCE_FIRST_SEEN` únicamente en el lote 5, manteniendo una copia limpia pareada. El notebook 06 verifica y exporta esa alteración. Ver `docs/evidencia/simulacion_produccion.md` para cohortes, censura, reintentos y evidencia. Alertas y reentrenamiento permanecen fuera de este paso.

## Monitoreo y Grafana

Implementación actual: `monitoreo/`, flujo `monitoreo.yml`, tabla `MONITOREO`, exporter y dashboard `batch-monitoring.json`. Ver `docs/evidencia/monitoreo.md` para referencia, calidad, alertas y límites de CV. Las propuestas siguientes conservan pendientes de calibración, no describen alertas activadas automáticamente.

El sistema provisiona Prometheus, paneles HTTP y 21 paneles de monitoreo por lote. Los puntos siguientes describen el alcance, con calibración y resultados finales todavía parciales:

- Por lote: histograma scores, tasa de cada decisión, PR-AUC/F0.5 por evento, costo vs regla/no actuar.
- Calidad: faltantes por feature, fuera de rango y desconocidos, incluyendo entradas rechazadas por API.
- PSI con bins fijados desde train; KS para numéricas y chi² para categóricas cuando existan. Si la firma es solo numérica, documentar no aplicabilidad de chi² en lugar de inventar categorías.
- Grafana: selector lote/version, alertas y reentrenamientos como anotaciones; trazabilidad hacia filas Snowflake.
- Exportador Python: lee MONITOREO y expone agregados con labels acotadas. Snowflake conserva todos los lotes, aunque expire la retención Prometheus.

Provisioning contrastado con [Grafana](https://grafana.com/docs/grafana/latest/administration/provisioning/) y
scrape con [Prometheus](https://prometheus.io/docs/prometheus/latest/configuration/configuration/).
El contenedor API sigue el patrón [FastAPI Docker](https://fastapi.tiangolo.com/deployment/docker/).
Las versiones de imágenes son pins iniciales, no una afirmación de ser las últimas ni una certificación de runtime.

| Entradas | Desempeño maduro | Diagnóstico | Acción propuesta |
|---|---|---|---|
| Cambian | Se mantiene | Deriva de datos sin impacto | Revisar fuente y vigilar; no entrenar por PSI solo |
| Cambian | Cae | Deriva de datos con impacto | Corregir calidad; evaluar disparador de reentrenamiento |
| Estables | Cae | Posible deriva conceptual | Revisar labels/acción y reentrenar si se confirma |
| Cualquiera | No maduro | Diagnóstico incompleto | Guardar métricas de datos; esperar target |

## Alertas y reentrenamiento

| Métrica | Umbral | Ventana | Severidad | Receptor | Acción |
|---|---|---|---|---|---|
| PSI por feature | Calibrado para edad, pisos por grupo para el resto | 1 lote | Alta | Equipo de datos | Revisar registros de entrada y calidad |
| Costo servido a k=20 | Mayor que el costo de no actuar, ≥20 eventos | Prefijo maduro acumulado | Alta | Equipo de datos/modelo | Revisar etiquetas y costo. Evaluar el disparador si persiste 2 lotes |
| PR-AUC por evento | Menor al límite de CV comparable, ≥20 eventos | Prefijo de extensión equivalente | Alta | Equipo de datos/modelo | Diagnosticar una caída y evaluar reentrenamiento si persiste 2 lotes |

El flujo revisa el resultado tras producción, los domingos a las 03:00 en Guayaquil o por ejecución manual. Si carece de disparador o soporte, persiste la decisión negativa. La pausa dura hasta 24 horas y solo un dictamen favorable con mejora económica mueve el champion. El H200 ajusta con el snapshot de PSet 3 y el coordinador conserva el diario y el estado de alias. [Política, evidencia y comandos](evidencia/reentrenamiento.md).

Para un nuevo replay tras promoción, el lazo verifica el parentesco de versiones y corridas hasta el champion original de la CV. Se consulta la ventana nueva de entrenamiento. La CV técnica heredada queda descriptiva y la calibración PSI anterior queda explícitamente desactivada hasta calibrar el nuevo ajuste. Los replays de fechas anteriores al embargo de un champion reentrenado son diagnósticos retrospectivos.

## Ética, respaldo y resultado

Se reporta desempeño por edad original. El equipo de almacenamiento/SRE conserva control de los tickets y del interruptor `FORCE_FALLBACK`. Los tres criterios de retirada están configurados en `src/res/config/retraining/etica.yml`. Hoy el interruptor responde con el dummy del PSet 3 (`pset3-dummy-prior`, cero alertas), que es lo que muestra la escena 7 del video. La regla R_198 se habilita tras exportarla con `python -m retraining.respaldo` y montarla en `FALLBACK_EXPORTED_DIR`; sigue pendiente. El registro por lote distingue el costo del champion servido, la regla y no actuar. [Evidencia y límites](evidencia/etica_y_negocio.md).
