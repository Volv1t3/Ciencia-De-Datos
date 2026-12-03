# Monitoreo por lote

## Revisión actual de §6.3 y §6.4 — 2 de diciembre de 2026

La demostración operacional ampliada **ya se ejecutó**. El estado «cohorte mayor pendiente» es obsoleto. La corrida `nov2019_2048ssd_20261202` terminó en SUCCESS, con 2048 SSD, 50 204 observaciones por escenario y 16 informes MONITOREO. La revisión inicial no modificó umbrales ni decisiones. La corrección posterior añade el ciclo de vida y el contexto de alertas sin recalibrar PSI.

| Requisito | Estado revisado | Evidencia |
|---|---|---|
| §6.3: métrica, umbral, ventana, severidad, receptor y acción | Funcional | Todas las alertas guardadas contienen esos campos. La acción se determina en Python. El receptor es lógico y el canal elegido es log Kestra, permitido por la especificación |
| §6.3: ejecutar después del lote, guardar MONITOREO y emitir log | Funcional | Subflow por lote y refresh al madurar, corrida completa y 16 registros por escenario/lote |
| §6.3: deriva inducida alerta y controles clean no | **No cumple selectividad** | Los ocho lotes clean alertan. El lote 5 alterado no agrega ninguna feature a las ya alertadas |
| §6.3: documentar falsas alarmas y ajustes | Evidencia actualizada | Notebook 07 y `revision_63_64.json` conservan todos los resultados y distinguen alarma en control sin alterar de falso positivo estadístico confirmado |
| §6.4: tablero sistema/modelo/deriva por lote | Base operativa, parcial | 20 paneles provisionados, selector lote/escenario y scrape up=1. Cronología durable conectada a Prometheus, anotaciones por evento y wrapper de entrenamiento disponibles. El flow real de §7 sigue pendiente |

### Resultado operacional real

Las alertas son por **feature y lote**, no episodios de mantenimiento por SSD. Los conteos siguientes no son incidentes independientes ni cantidades de fallas físicas.

| Lote | Filas por escenario | Features alertadas clean | Features alertadas drift | PSI edad clean | PSI edad drift |
|---|---:|---:|---:|---:|---:|
| 1 | 7431 | 32 | 32 | 2,9323 | 2,9323 |
| 2 | 7674 | 30 | 30 | 2,8613 | 2,8613 |
| 3 | 5787 | 75 | 75 | 2,8734 | 2,8734 |
| 4 | 5804 | 96 | 96 | 2,9236 | 2,9236 |
| 5 | 5823 | 75 | 75 | **2,9721** | **6,8265** |
| 6 | 5819 | 96 | 96 | 2,9877 | 2,9877 |
| 7 | 5848 | 96 | 96 | 3,0099 | 3,0099 |
| 8 | 6018 | 57 | 57 | 2,9990 | 2,9990 |

Todos los lotes superan el soporte mínimo. Hay 557 combinaciones feature/lote alertadas en cada escenario y los conjuntos de features alertadas son idénticos entre ambos. La alteración de edad cambia claramente el PSI, pero el booleano de alerta ya era positivo. El control de identidad del notebook prueba que el detector responde a una alteración, pero no acredita especificidad en el replay real.

**Cambiar solo el umbral global no puede resolver esta corrida.** El PSI máximo clean es 10,967926, en `R_180_PREV_COUNT_7D` del lote 5. Para silenciar todo clean se necesitaría un umbral al menos igual a ese máximo. La edad inducida tiene PSI 6,826543 y las demás features son iguales a clean, por lo que ese umbral también silenciaría el escenario alterado. Esta observación diagnostica la limitación de una regla global, no propone calibrar usando el lote inducido.

La corrección posterior conserva esta evidencia anterior y añade una política de edad calendarizada y tiers de warning/alta, sin declarar resuelta la selectividad de las otras features.

«Clean» significa sin modificación inducida. La cohorte de noviembre puede presentar deriva temporal real, envejecimiento y cambios de cobertura frente a la mezcla de entrenamiento. Por tanto **8/8 controles sin alterar alertan** describe el fallo de aceptación experimental, no una tasa de falsos positivos estadística demostrada del 100 %. No hay ground truth de estabilidad que permita afirmar que todas esas alertas sean falsas.

### Brechas operacionales encontradas en la revisión inicial

Actualización: los puntos 1, 2 y 5 están corregidos. Véase [ciclo de vida y entrega](ciclo_de_vida_alertas.md). Los puntos 3 y 4 ya tienen feed Prometheus, anotaciones y un productor para procesos reales de entrenamiento, descritos en el [diseño de eventos](diseno_eventos_monitoreo.md). La ejecución real de §7 sigue pendiente. El punto 6 ahora tiene warning bajo activo y calibración parcial de edad. Véase [calibración PSI](calibracion_psi.md). Las descripciones siguientes documentan el comportamiento anterior.

1. **Contexto de logs incompleto.** `monitoreo/cli.py` emite `monitoring_alert` sin lote, escenario, versión ni run en el MDC. Durante el refresh final, el log incluso identifica flow `monitoreo` y task `all`, aunque execution ID pertenece a `produccion_lotes`. MONITOREO sí tiene columnas identificadoras, pero un mensaje aislado no permite reconstruirlas sin joins y contexto adicional.
2. **Sin ciclo de vida de alerta.** Cada refresh vuelve a emitir las alertas del informe. El MERGE hace idempotente el snapshot, pero no las notificaciones ni su historial. Hace falta un ID estable, primera detección, actualización/resolución y política explícita de renotificación.
3. **Anotaciones desde estado persistente.** El dashboard consulta `pset4_batch_alerts > 0`. Ese valor expresa un conteo activo y se publica en cada scrape. No contiene un timestamp único de detección y no garantiza una historia de eventos. Se deben distinguir reloj real de ejecución y fechas lógicas de los lotes.
4. **Sin fuente de eventos de reentrenamiento.** No existe un feed en el exportador ni una consulta correspondiente en el dashboard. No inventar eventos es correcto, pero la capacidad de mostrar los futuros eventos reales todavía debe implementarse. Promociones y rollbacks no son eventos de entrenamiento.
5. **Selector CV inconsistente.** El panel 16 filtra la media por lote y escenario, pero consulta `pset4_batch_cv_std` sin filtros. Para clean/lote 1, la media devuelve una serie y la std devuelve 16. Se debe aplicar el mismo selector a ambas.
6. **Configuración sin efecto.** `psi_warning=0.10` está declarado pero no se utiliza para emitir advertencias. La regla activa es únicamente `psi_alert=0.25` con severidad alta.

### Próximo trabajo necesario para cerrar los requisitos

- Construir controles temporales limpios independientes y revisar la representatividad del muestreo de referencia. La calibración de PSI utiliza features de Snowflake y **no necesita esperar los OOF de PR-AUC**.
- Definir umbrales por feature o familia de features a partir de esos controles, con soporte y una política justificada para edad y cobertura. Reservar controles distintos para validación. No subir el umbral global hasta ocultar alertas legítimas ni elegirlo observando el lote inducido.
- Repetir el experimento con la política congelada y conservar tanto alarmas como ausencia de alarmas. Si persisten alertas en clean, documentar hipótesis, evidencia y ajustes, sin asumir que toda diferencia es falsa.
- Verificar las próximas detecciones operacionales en el feed ya conectado al tablero.
- Integrar el wrapper de eventos disponible en el entrenamiento real de §7 cuando se implemente. El feed vacío no implica un entrenamiento ejecutado. El filtro CV ya está corregido.

### Verificación realizada

Notebook 07 reejecutado con los 16 informes de la cohorte ampliada. El análisis comprueba plantilla completa, conteos, igualdad de conjuntos alertados y la imposibilidad de separar esta corrida con un único umbral global. Se verificaron Prometheus up=1, identidad de la cohorte live, dashboard HTTP 200 con 20 paneles, resultados reales de las consultas CV y logs rotados. La revisión de dashboard se realizó por configuración/API y consultas, no mediante inspección visual del render. Artefacto reproducible: `revision_63_64.json`.

---


## Implementación

Kestra ejecuta `monitoreo.yml` después de cada lote puntuado e ingerido. Al liberar los targets restantes, `produccion_lotes.yml` refresca las ocho evaluaciones. El worker crea `MONITOREO` si falta y hace MERGE por simulación, escenario y lote, conservando versión y run. La API sigue sin escribir Snowflake.

`monitoreo.cli reference` congela un máximo de 2048 observaciones, seleccionadas por SHA-256 de SSD/fecha entre 128 SSD previamente elegidos por hash, de enero de 2018 a septiembre de 2019. Calcula la edad antes del filtro temporal, igual que PSet 3. Conserva query ID, hash SQL, versión, run y muestras por feature. Es una aproximación de distribución del período de entrenamiento, no una reconstrucción del subconjunto exacto usado por `fit`. La referencia incluye julio para describir el modelo realmente desplegado y registra la infracción del protocolo original. No se presenta como entrenamiento corregido. Al existir una referencia no se modifica por reintentos.

Para ejecutar sobre una simulación existente:

```sh
docker compose --env-file src/res/env/.env exec -e SIMULATION_ID=nov2019_live2_calendar_20261202 transactions-ingestion python -m monitoreo.cli reference
docker compose --env-file src/res/env/.env exec -e SIMULATION_ID=nov2019_live2_calendar_20261202 transactions-ingestion python -m monitoreo.cli all
```

## PSI y pruebas estadísticas

Se congelan deciles desde la referencia, con colas infinitas y un bucket separado para faltantes. Cortes repetidos se eliminan. Se aplica pseudoconteo 0,5 para evitar logaritmos de cero. PSI es `sum((actual-referencia)*log(actual/referencia))`. Los valores 0,10 (advertencia exploratoria) y 0,25 (alerta) son convenciones iniciales, no límites con tasa de falsos positivos garantizada. La configuración requiere 100 observaciones por lote y 500 de referencia para emitir alertas. No se baja el soporte para forzar alertas sobre la prueba mínima de dos SSD.

KS de dos muestras respalda numéricas, sin decidir la alerta por su p-value. Para categóricas se conservan categorías de referencia, bucket desconocido y bucket faltante, y se aplica chi-cuadrado solo cuando los conteos esperados son al menos cinco. La firma actual tiene 419 floats y no tiene categorías nominales. Por tanto chi-cuadrado y categorías desconocidas no aplican a este modelo. No se convierten flags numéricos artificialmente en categorías.

El rango observado de referencia se informa aparte como diagnóstico de datos. No sustituye los límites físicos/contractuales Pydantic. Exceder el máximo de una muestra pequeña puede ser legítimo. Los faltantes se calculan por feature en los inputs aceptados. Los rechazos de API se cuentan por campo conocido y razón (ausencia, rango, categoría, tipo/contrato), con labels acotadas para evitar cardinalidad por nombres arbitrarios enviados por clientes. No se registran cuerpos rechazados con información sensible.

## Modelo y concepto

Se guardan histograma de scores con diez bins [0,1], tasas de decisiones, latencia p50/p95 de las clasificaciones auditadas y métricas maduras existentes, incluidos costos para k=1..50. Las métricas de sistema completas provienen de histogramas y contadores HTTP de Prometheus e incluyen solicitudes rechazadas.

La referencia CV del champion v5 se conserva en `config/monitoreo/cv.json`: media PR-AUC por evento 0,02052745 y std 0,01918157. Con dos desviaciones el límite resulta negativo. Además, los folds CV cubren dos meses y la simulación evalúa prefijos maduros acumulados, no ventanas equivalentes. **No es válido declarar deriva conceptual comparando esas ventanas automáticamente.** Se exportan media, std, límite y `cv_comparable=false`, con motivo explícito. La implementación permite la comparación cuando se proporcione una referencia de igual ventana y soporte de al menos 20 eventos, y el límite sea positivo. No cambia esa bandera para aprobar artificialmente el requisito.

| Entradas | Desempeño comparable | Diagnóstico | Acción |
|---|---|---|---|
| Cambian | Se mantiene | Deriva de datos sin impacto | Revisar fuente y vigilar |
| Cambian | Cae | Deriva de datos con impacto | Revisar calidad y evaluar reentrenamiento |
| Estables | Cae | Posible deriva conceptual | Revisar labels y modelo antes de reentrenar |
| Cualquiera | No comparable o no maduro | Evidencia insuficiente | Guardar diagnóstico y esperar evidencia comparable |

## Alertas y tablero

`src/res/config/monitoreo/alertas.yml` define métrica PSI, umbral 0,25, ventana un lote, severidad alta, receptor equipo de datos/modelo y acción. El informe conserva cada alerta y Kestra emite `monitoring_alert` como JSON MDC con todos sus campos. No se envían correos ni Slack y no se dispara reentrenamiento.

El exportador read-only publica snapshots durables en el puerto 9108, limitado a una simulación seleccionada con `MONITORING_SIMULATION_ID`. Prometheus lo consulta cada 15 segundos. El tablero provisionado `PSet 4 · Batch monitoring` permite seleccionar escenario/lote y muestra sistema, scores, decisiones, faltantes, rangos, rechazos, PSI, KS, CV, desempeño maduro, sensibilidad de costo y alertas. Los reentrenamientos no existen aún y no se fabrican anotaciones de eventos no ocurridos. Cada snapshot corresponde al último estado del lote, no a una serie de nuevas observaciones cada vez que Prometheus lo scrapea.

## Límites de la demostración inicial histórica (dos SSD)

La prueba inicial de dos SSD tenía 5–8 observaciones por lote, muy por debajo del soporte mínimo. No permite afirmar que el lote alterado dispare una alerta válida. El notebook 07 incluye un control pareado con suficiente soporte para probar el detector, pero esto no sustituye la ejecución de una cohorte operacional mayor. Los lotes limpios pueden diferir naturalmente de la referencia de entrenamiento por edad, cambios temporales o muestreo. Si generan alertas, se deben conservar y revisar, ajustar bins/soporte/umbral con controles de entrenamiento reservados y volver a validar. No se elige el umbral usando el lote alterado ni se ocultan falsas alarmas.

## Evidencia live inicial del 2 de diciembre de 2026 (dos SSD)

Referencia real: 2048 SSD-días entre 128 SSD elegidos por hash. Query Snowflake `01c8cf63-0004-efb7-0000-7599002c621e`. Se verificaron 16 registros únicos de MONITOREO (dos escenarios × ocho lotes). La ejecución Kestra `24pFWteGcNSE9AE2pRLoOA` terminó SUCCESS para el lote 5. Prometheus informa `up{job="monitoring"}=1`. Grafana devuelve el dashboard provisionado con 17 paneles. El notebook 07 se ejecutó sin errores.

Todos los lotes de esa corrida inicial contenían solo 5–8 filas. Sus PSI máximos superan 0,25 incluso en clean (aproximadamente 1,35–4,31). Una regla ingenua sin gate de soporte habría alertado en **los ocho lotes limpios**. No se etiquetan automáticamente como falsas alarmas estadísticas: hay tanto muestra insuficiente como posible deriva temporal real. El gate suprime las alertas y explicita soporte insuficiente. El PSI de edad en el lote 5 pasa de aproximadamente 1,0503 (clean) a 1,4528 (drift), pero ese tamaño de muestra no acredita una detección operacional fiable. El control pareado de referencia sí supera el soporte mínimo y verifica clean sin alerta y lote 5 alterado con alerta.

En esa revisión inicial faltaba ampliar la cohorte y calibrar con controles independientes. La ampliación ya se completó y su resultado se analiza al comienzo de este documento. No se marca como cumplida por el control de identidad del notebook. El snapshot agregado de evidencia está en `monitoreo_live.json`.

Validación inicial histórica: **41 pruebas pasaron** en host y en imagen Linux Python 3.12 sin red. `docker compose config --quiet` y `git diff --check` pasan. Se reconstruyeron API, worker y exportador. El exportador tiene montaje de snapshots en solo lectura. El notebook 07 conserva salidas ejecutadas. No se corrigió ni se volvió a entrenar el modelo.

## Adaptador de ventanas CV

Se añadió `monitoreo/cv_windows.py` y la importación opcional `monitoring_cv_windows.json`. Reconstruye prefijos mensuales a partir del OOF real y conserva media/std originales y recalculadas. Su percentil inferior es provisional y requiere soporte; no se habilita con estadísticas agregadas ni con scores in-sample. Ver `ventanas_cv_comparables.md`. La extracción OOF sigue pendiente de acceso al H200.
