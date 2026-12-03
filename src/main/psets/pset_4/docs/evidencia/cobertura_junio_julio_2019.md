# Junio y el embargo histórico de julio de 2019

## Resultado

Consulta directa a `S_CDATOS_PSET2.S_CDATOS_PSET2_OBT.OBT_MC1_RN`, el 2 de diciembre de 2026. Junio y julio contienen suficientes positivos para probar mecánicamente la puntuación, unión de targets maduros y métricas. **No son holdouts independientes del champion actual**. No se incorporan a la evaluación oficial de noviembre ni se agregan sus métricas a ella.

| Mes | Filas | Target 0 | Target 1 | Target nulo | SSD con target 1 | SSD anticipables |
|---|---:|---:|---:|---:|---:|---:|
| Junio | 5 066 277 | 4 984 518 | 27 319 | 54 440 | 1 778 | 1 675 |
| Julio | 5 284 228 | 5 184 427 | 29 660 | 70 141 | 2 085 | 1 882 |

SSD anticipable significa al menos una observación etiquetada con `DAYS_TO_FAILURE BETWEEN 7 AND 30`, conforme al dominio PSet 1/PSet 3. Las filas positivas de un mismo disco en días sucesivos no representan fallas independientes. La prevalencia entre filas etiquetadas es aproximadamente 0,545 % en junio y 0,569 % en julio.

Junio tiene 29 fechas observadas, sin datos el 13 de junio. Julio tiene 31. Una partición exploratoria mediante `NTILE(8)` sobre fechas observadas, independiente de los targets, produjo ocho grupos no vacíos por mes:

| Lote | Junio, fechas observadas | Filas positivas | SSD anticipables | Julio, fechas observadas | Filas positivas | SSD anticipables |
|---|---|---:|---:|---|---:|---:|
| 1 | 1–4 | 3 373 | 827 | 1–4 | 3 816 | 856 |
| 2 | 5–8 | 3 615 | 906 | 5–8 | 3 746 | 843 |
| 3 | 9–12 | 3 910 | 811 | 9–12 | 3 637 | 808 |
| 4 | 14–17 | 3 753 | 872 | 13–16 | 3 592 | 801 |
| 5 | 18–21 | 3 808 | 892 | 17–20 | 3 507 | 814 |
| 6 | 22–24 | 2 989 | 875 | 21–24 | 3 885 | 924 |
| 7 | 25–27 | 2 953 | 872 | 25–28 | 4 203 | 1 006 |
| 8 | 28–30 | 2 918 | 835 | 29–31 | 3 274 | 982 |

Los mismos SSD pueden aparecer en varios lotes. No se suman sus conteos para estimar eventos únicos. Estos resultados describen la población completa de cada mes, no garantizan positivos en una muestra arbitraria de dos o 64 SSD. Tampoco establecen por sí solos precisión estadística suficiente para una decisión de promoción.

## Qué embargo existe realmente

El manifiesto de PSet 2, `pset_2/src/main/python/spark/notebooks/mc1_manifiesto_experimento.json`, define entrenamiento hasta el **30 de junio**, embargo en **julio**, validación agosto–septiembre, embargo octubre y prueba noviembre. Junio era el final del entrenamiento, no el embargo.

PSet 3 sustituyó esa validación fija por CV expansiva dentro del entrenamiento hasta el 30 de septiembre. Su `EmbargoTimeSeriesSplit` produce estos límites con las fechas reales del conjunto de entrenamiento:

| Fold | Fin exclusivo de entrenamiento | Validación inicio | Validación fin exclusivo |
|---|---|---|---|
| 1 | 2019-01-02 | 2019-02-01 | 2019-04-01 |
| 2 | 2019-03-02 | 2019-04-01 | 2019-06-01 |
| 3 | 2019-05-02 | 2019-06-01 | 2019-08-01 |
| 4 | 2019-07-02 | 2019-08-01 | 2019-10-01 |

Por tanto, junio–julio son validación del fold 3 y vuelven a utilizarse en etapas posteriores. El embargo del último fold empieza el 2 de julio, sin excluir ese período del ajuste final. `notebooks/05_seleccion.ipynb` carga train hasta `FIN_ENTRENAMIENTO=2019-09-30`, aplica `muestra_por_disco` y ejecuta `fit`. La muestra retiene todos los SSD con alguna fila positiva y 15 % de los sanos. No puede suponerse que los positivos de junio estuvieran reservados.

Se verificó el alias live `ssd-failure-modelo@champion`: versión 5, run `ee39486d8f394a31898a059488f704eb`, `frac_sanos_train=0.15`, dataset SHA-256 `c0b1ea5c055579e01023c006e04a040686c8a32a4f8512ceddb7070b0f2a111c`. El parámetro `datos_fecha_corte=2019-12-30` describe el snapshot completo, **no** la última fecha de ajuste. La partición se determina con el código y el notebook de entrenamiento.

## Uso permitido en esta fase

Junio y julio serían escenarios adicionales de integración histórica con la etiqueta explícita **in-sample**. Su abundancia de positivos permite ejercitar cálculos que la prueba mínima de noviembre con dos SSD no activó. Sin embargo, usar sus scores para demostrar desempeño fuera de tiempo del champion o mezclarlos con noviembre introduciría fuga temporal.

Para evaluar junio de manera independiente se necesita un artefacto ajustado solo hasta abril y un embargo de mayo de al menos 30 días, o evidencia equivalente de exclusión del período y de ausencia de datos futuros. Para julio se necesita un corte anterior con el mismo cuidado. No basta cambiar las fechas del flujo actual. No se reentrenó ni se alteró el champion como parte de esta revisión.

La simulación oficial conserva noviembre. Para obtener eventos en ella se debe ejecutar una cohorte mayor predefinida o el holdout completo. El modo de dos SSD es exclusivamente una verificación de integración, nunca una estimación del desempeño.

## Evidencia reproducible

`cobertura_junio_julio_2019.json` conserva conteos mensuales y por lote, timestamp UTC y query IDs de Snowflake. Las consultas agrupan por mes y usan `COUNT_IF(TARGET_30D=1)`, `COUNT(DISTINCT IFF(TARGET_30D=1,SSD_KEY,NULL))` y la ventana de anticipación 7–30. Para lotes se aplica `NTILE(8)` sobre fechas distintas por mes antes de unir con la OBT. No se modificó ninguna tabla de Snowflake, ninguna configuración de producción ni los tests.
