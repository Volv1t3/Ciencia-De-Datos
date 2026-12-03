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

Cada regla debe guardar métrica/umbral/ventana/severidad/receptor/acción. Empezar por log de Kestra;
correo/Slack requieren configuración posterior. Diseño para calibrar:

| Métrica | Umbral propuesto | Ventana | Severidad | Receptor | Acción |
|---|---|---|---|---|---|
| PSI por feature | >0.25, validar con lotes limpios | 1 lote | Alta | Equipo datos (log Kestra) | Revisar fuente; KS/chi² de respaldo |
| Costo frente a regla | Mayor que regla | 2 lotes maduros consecutivos | Alta | Equipo modelo | Evaluar retrain con holdout separado |
| PR-AUC por evento | < media_CV − 2 std_CV | 2 lotes maduros | Alta | Equipo modelo | Diagnosticar; si límite <=0, no usarlo como único trigger |

PSet 3 tiene variación CV alta; no asumir que media−2std sea un umbral útil. Calibrar con evidencia y combinar con costo.
Calendario propuesto semanal, domingo 03:00 America/Guayaquil, expresado en `.env`; **aún no hay Schedule activo**.
Mantener también disparo por desempeño para cubrir la rúbrica. Una ejecución sin nuevos labels debe omitir el entrenamiento con motivo auditable.

Ventana propuesta: histórico maduro más lotes nuevos maduros. Reservar el lote etiquetado más reciente para evaluación,
excluirlo de ambos entrenamientos y respetar embargo 30 días; si no se puede demostrar independencia, no promocionar.
Reentrenar mismos hiperparámetros/preparación; no repetir tuning. Registrar fase=reentrenamiento, motivo, ventana, hashes, seed y commit.

Verificación 2026-12-02: la inspección live de 192 runs MLflow confirmó que la std CV existente es de PR-AUC, no de costo. El costo FP/FN se calcula con OOF agrupado y se exporta por k en notebook 05, sin costos por fold registrados. El commit posterior `37d69c69` ya aporta costos por fold y su std, validados en `docs/evidencia/pset3_costos_cv/`. La calibración económica sigue pendiente de alinear política, ventana y k; ver `docs/evidencia/promocion_pset3_negocio.md` y su snapshot JSON. Se necesitan OOF pareadas reales y fijar k/política antes de implementar el gate.

Promoción implementada en `retraining/promocion.py`: costo(champion) − costo(challenger) > desviación de diferencias de costo entre pliegues emparejados,
ambos evaluados a igual k/presupuesto/ventana. Calcular esa desviación con costos; no comparar unidades de costo con std de PR-AUC.
Ver `docs/evidencia/promocion_y_rollback.md` para contratos, política de presupuesto, k explícito y prueba live. El CLI implementa plan, promoción explícita, rollback y reconciliación. La pausa del futuro flujo Kestra §7 se integrará aparte. Solo si cumple, pasar a pausa humana; guardar aprobación o rechazo y motivo. Rechazo conserva champion.
Modelo y código tienen riesgos distintos: CI puede publicar imagen, pero no demuestra mejora económica de un modelo nuevo.
La aprobación en Kestra es un requisito del producto final; no una solicitud de permiso para organizar estos archivos.

## Ética, supervisión y retirada

Subgrupo propuesto: edad del SSD con cortes definidos desde train, soporte de eventos y tasas por decisión.
No usar MODEL_CODE como segmentación artificial: el caso ya es MC1. Comparar costo de reemplazos innecesarios para mantenimiento
(FP) y fallas no anticipadas para operaciones/usuarios del almacenamiento (FN).
La acción propuesta es enviar a revisión de mantenimiento; verificar la redacción exacta y supervisión humana con el memo PSet 1 pendiente.

Tres criterios propuestos (validar umbrales y observabilidad):

1. Costo > baseline durante 2 lotes maduros tras retrain: activar baseline y revisar continuidad del modelo.
2. Ausencia de modelo válido o contrato incompatible en una carga: usar baseline validado, alertar y bloquear promoción.
3. PR-AUC de un subgrupo cae >50% frente a su referencia en 2 ventanas maduras con soporte suficiente: revisión humana, ajuste o fallback del grupo; fijar soporte mínimo antes de activar.

FORCE_FALLBACK está implementado y probado con el baseline real. Falta la demostración operacional auditada y su inclusión en el video.
