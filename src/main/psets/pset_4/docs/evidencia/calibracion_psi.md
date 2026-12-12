# Diagnóstico y calibración PSI por feature

## Qué estaba ocurriendo

PSI ya se calculaba individualmente para las 419 features. El error de política era aplicar el mismo umbral 0,25 a todas sin calibración temporal, y no utilizar `psi_warning=0.10`. Comparar el PSI máximo de una feature clean con el PSI de otra feature alterada no permite decidir si el detector funciona. Son distribuciones y bins diferentes.

La comparación pareada de noviembre confirma que solo cambia `DAYS_SINCE_FIRST_SEEN` en el lote 5. Las otras 418 features tienen los mismos resultados clean/drift. No hay contaminación del lote alterado hacia otros lotes. Lo que cambia es la severidad de una condición que ya estaba activa con la regla anterior.

| Feature, lote 5 | PSI clean | PSI alterado | Explicación |
|---|---:|---:|---|
| Edad observada | 2,972105 | 6,826543 | El período histórico mezcla edades anteriores. La flota envejeció y luego se añadió un año sintético |
| `R_180_PREV_COUNT_7D` | 10,967926 | 10,967926 | La cobertura histórica de observaciones cambió en ambos escenarios |

El máximo de edad en la referencia era 635 días. El 63,34 % de las edades clean del lote 5 ya excedían ese máximo. No es un defecto aritmético que ambas edades alerten frente a esa referencia. «Clean» significa sin modificación inducida, no distribución estacionaria demostrada.

`R` significa raw y `N` normalizado por el fabricante, según la documentación de PSet 2. El modelo usa columnas R y derivadas de ventanas, además de la edad. No hay evidencia de que esas columnas deban ser gaussianas o estacionarias. La misma función de normalización no garantiza la misma distribución de entrada. Los `COUNT`, `PREV_COUNT` y flags `VALID` se construyen en Spark a partir de observaciones disponibles, no son valores normalizados por Alibaba. Véanse `build_window_statistics` de `pset_2/src/main/python/spark/jobs/build_mc1_obt.py` y `docs/historial/pset_2/05_spark_obt.md`.

## Evidencia de cobertura en Snowflake

Se consultó una cohorte histórica hash de 512 SSD sin usar labels. Faltan las observaciones de noviembre 9–12. En días sucesivos la media de `R_180_PREV_COUNT_7D` pasa de aproximadamente 6,7 a 5,76, 4,83, 3,87 y finalmente alrededor de 2,95 durante noviembre 19–22. Es el efecto esperado de la ventana anterior de siete días después del hueco.

Una alarma sobre esa feature describe un cambio real de cobertura compartido por clean y drift. Reentrenar directamente por ese cambio puede modelar una anomalía del pipeline en vez de resolverla. Las alertas de `COUNT` y `VALID` ahora se marcan `feature_group=coverage`, recomiendan revisar la fuente y llevan `retraining_candidate=false`. Esto no apaga la alerta de calidad.

## Calibración independiente ejecutada

Se recuperaron las fechas exactas de las 2048 observaciones de la referencia original y se verificó la identidad del SQL y la secuencia de edades. Se extrajeron 31 644 filas en 62 bloques temporales de cuatro días, hasta 512 filas por bloque. La cohorte se seleccionó por hash de SSD a partir de datos previos a octubre, sin labels.

- Fit: 46 bloques de enero a junio de 2019.
- Validación: 16 bloques de agosto y septiembre de 2019.
- Julio se excluyó de los controles por embargo. Esto no modifica la referencia del modelo ya entrenado, que conserva julio por la infracción de protocolo documentada en PSet 3. Ningún dato de octubre o noviembre entró en el fit ni en la validación de umbrales.
- Los bins siguen congelados en la referencia. Para cada feature se calcularon cuantiles empíricos 0,95 y 0,99 de PSI por bloque, con mínimos de efecto 0,10 y 0,25. Con 46 bloques, el cuantíl 0,99 por método `higher` coincide con el máximo observado de fit. No se interpreta como garantía de error al 1 %.

Los bloques adyacentes y los SSD repetidos no son observaciones independientes. Además, la referencia original de 128 SSD y los controles de 512 SSD pueden compartir discos y tienen distinto tamaño. Los cuantiles son una política exploratoria por feature, no una garantía de error de familia para 419 pruebas. Las reglas convencionales 0,10/0,25 tampoco constituyen pruebas de hipótesis calibradas, como explica [Yurdakul y Naranjo, Statistical properties of PSI](https://files.wmich.edu/s3fs-public/attachments/u730/2022/PSIfinal.pdf).

### Resultado: no se aprobó el candidato completo

Las features `R_9`, `R_173` y sus medias de 7, 14 y 30 días superaron sus umbrales candidatos en las 16 ventanas de validación. Otras features también fallaron en algunas ventanas. El candidato completo quedó `validation_failed`. No se desplegaron esos umbrales ni se los ajustó observando noviembre para forzar ausencia de alarmas.

La revisión posterior encontró acumulación temporal dentro de los mismos SSD y una fuerte influencia de la referencia pooled. Véase [diagnóstico R_9 y R_173](r9_r173_diagnosis.md). «Falló validación» describe la política de umbrales, no datos de entrenamiento inválidos. No se puede afirmar que todas las diferencias son falsas alarmas ni elevar un umbral global hasta ocultarlas. Esta parte del bloqueo de selectividad sigue abierta.

## Política de edad validada y activada por separado

La edad proviene de `DATEDIFF(first_seen, observation_date)`, calculado antes del filtro temporal, igual que PSet 3. Aun con el mismo SSD, sumar días de calendario desplaza esa distribución. Para diagnosticar cambios adicionales se usa:

```
edad_residual = DAYS_SINCE_FIRST_SEEN − días(observation_date − 2018-01-01)
```

Para una fecha de primera observación fija, el resultado es constante. La comparación mide cambios en la composición de cohortes first-seen y anomalías de edad adicionales al paso del tiempo. Se conserva el censurado por la izquierda del dataset y no se interpreta como edad física de fabricación.

Se genera una referencia residual exclusivamente con los valores y fechas de entrenamiento ya congelados. Sus bins se congelan también. La fecha de cada observación del lote se usa individualmente, no la fecha final del lote ni el reloj acelerado de evaluación de labels. La misma transformación se aplica a los controles históricos y a los lotes. No hay joins con futuros labels ni cambio de inputs de inferencia.

En las 16 ventanas de validación, el PSI residual fue de 0,00999 a 0,04765. Pasó los umbrales warning 0,10 y alert 0,25. Se activó solo `DAYS_SINCE_FIRST_SEEN`, con estado `partially_validated`, mediante `config/monitoreo/psi_calibration.json`. Las otras 418 features conservan `threshold_source=uncalibrated_default`. La configuración se vincula a versión, run y hash SQL de referencia. Un artefacto fallido o incompatible se rechaza.

Después de congelar esa política se hizo la evaluación shadow de noviembre, sin volver a ajustar umbrales:

| Lote 5, edad | Clean | Alterado |
|---|---:|---:|
| PSI original contra training | 2,972105 | 6,826543 |
| PSI residual usado para decidir | 0,063432 | 0,684845 |
| Decisión de edad | Sin warning | Alerta alta |

Las edades clean de los ocho lotes tuvieron PSI residual entre 0,06052 y 0,06425. La diferencia sintética de +365 días sigue presente en el residual y produce una alerta específica de edad únicamente en el lote alterado. La comparación original contra entrenamiento permanece visible en `features.<name>.psi`; `decision_psi` y `decision_basis` explican el diagnóstico utilizado para la política de edad.

![Comparación pareada de PSI de edad](psi_edad_pareado.png)

El modelo sigue viendo la edad original. Este ajuste no demuestra que su desempeño sea inmune al envejecimiento ni que los inputs hayan dejado de salir de los rangos históricos. El monitoreo de calidad y el PSI original siguen mostrando esos hechos.

## Warning, alta y reentrenamiento

Cada feature tiene `warning` y `alert` separados. Entre ambos umbrales se crea una advertencia de severidad baja y `retraining_candidate=false`. Por encima del umbral alto se crea una alerta. La igualdad exacta al umbral no lo excede. Las advertencias no se convierten en evidencia de deriva conceptual y no disparan entrenamiento automático.

Solo una alerta alta de una feature con calibración validada puede marcarse como candidata PSI para evaluar el modelo. Las features sin calibración conservan sus alarmas diagnósticas pero `retraining_candidate=false`. `retraining_candidate` es solo una clasificación de enrutamiento para §7, no una orden de entrenamiento ni una aprobación de promoción. Los avisos de cobertura se investigan por calidad de datos. El futuro proceso deberá considerar madurez de labels, desempeño, persistencia y política de aprobación.

La identidad estable de alerta no incluye nivel ni valor. Si una advertencia ya notificada escala a alta, queda un evento `updated` en el historial y en Grafana, pero no se reenvía el mismo alert ID. Se conserva la política `never_renotify` solicitada. Una calibración nueva tampoco inventa IDs para reenviar condiciones ya notificadas.

Prometheus conserva PSI original, PSI de decisión, umbrales por feature y conteos separados de warnings y altas. El dashboard tiene ahora 21 paneles. Grafana incorpora un panel de edad que muestra los cuatro valores. Se mantiene la fuente de eventos estable de la corrección anterior.

## Reproducibilidad

Las entradas de extracción y el candidato completo se conservan en el directorio durable de simulación, fuera de Git. Los query IDs, resultados resumidos y comparación pareada están en [psi_calibration_diagnosis.json](psi_calibration_diagnosis.json). Los módulos no sobrescriben una extracción o candidato previo.

```sh
python -m monitoreo.extract_calibration --simulation-dir /workspace/simulations/<simulacion>
python -m monitoreo.calibration --simulation-dir /workspace/simulations/<simulacion> --output /workspace/simulations/<simulacion>/psi_calibration_candidate.json
```

La selección parcial requiere `select_validated_features(candidate, ['DAYS_SINCE_FIRST_SEEN'])`. Rechaza seleccionar una feature que falló controles. No se debe cambiar `status` manualmente para saltarse la validación.

## Verificación final

Pasaron 94 pruebas en host y 94 en la imagen CI Python 3.12 sin red. La ejecución Kestra `51Nr78fK2jc4Itr8rOeZtF` del lote 5 terminó en SUCCESS. Se refrescaron los 16 snapshots con la calibración parcial y la clasificación de candidatos. La segunda pasada completa produjo cero notificaciones repetidas.

Prometheus confirmó scrape up=1 y las métricas por feature. Grafana provisionó 21 paneles. La verificación fue por API y consultas, sin inspección visual del render del tablero. La gráfica de este documento se generó y revisó por separado a partir de la evidencia congelada.

Solo `DAYS_SINCE_FIRST_SEEN` del escenario drift/lote 5 queda marcado como candidato PSI para evaluar reentrenamiento. Ninguna alarma de las otras 418 features ni ninguna advertencia baja autoriza ese enrutamiento. No se ejecutó entrenamiento ni se implementó el flow real de §7.

El requisito de selectividad global sigue abierto: clean aún presenta alertas de otras features. La etapa siguiente debe investigar las ocho features `R_9`/`R_173` y sus medias que fallaron todos los controles, además de la cobertura de ventanas. Evidencia operacional: [psi_live.json](psi_live.json).

## Política por grupo de feature (contadores acumulados y cobertura)

Para cerrar la selectividad sin subir un umbral global, la decisión de deriva ahora separa tres grupos (`monitoreo/psi_policy.py`, `monitoreo/assessment.py`, `config/monitoreo/alertas.yml`):

| Grupo | Features | PSI sobre el umbral alto | ¿Cuenta como data drift? |
|---|---|---|---|
| `coverage` | `*_COUNT_*`, `*_VALID_*` | Alerta `alert_type=calidad_datos`, se revisa la fuente | No |
| `cumulative_level` | `R_9`, `R_173`, `R_12` y sus `_MEAN_7D/14D/30D` | Advertencia de severidad baja | No |
| `sensor` (resto, incluidos `R_<n>_MEAN_SHIFT_*`) | 419 − las anteriores | Alerta `deriva_datos` | Sí |

**Por qué los contadores acumulados.** Las horas de encendido (R_9), el desgaste (R_173) y los ciclos de encendido (R_12) solo crecen con el uso: el 100 % de los SSD pareados es no decreciente ([diagnóstico](r9_r173_diagnosis.md)). Frente a una referencia fija de 2018 a septiembre de 2019, su *nivel* se desplaza con el calendario aunque no haya ninguna anomalía. Eso explica por qué esas ocho features fallaron las 16 ventanas de validación. La deriva real de estos atributos se observa en su *tasa de cambio* (`_MEAN_SHIFT_*`), que mantiene la política ordinaria. La lista es configurable (`cumulative_counters`); con una lista vacía se recupera el comportamiento anterior.

**Lo que no cambia.**
- `metric` sigue siendo `psi`, porque forma parte de la identidad durable de la alerta (`never_renotify`).
- El PSI original se reporta igual y se agrega `alert_type` al payload.
- Ningún umbral se ajustó mirando noviembre.

**Falsas alarmas que quedan y su explicación.** En los lotes clean 3–8 todavía alertan `R_9_MEAN_SHIFT_7D/14D`. Su ventana cruza el hueco real de datos del 9 al 12 de noviembre, el mismo que dispara las alertas de cobertura, así que es un artefacto de cobertura y no deriva del sensor. Se documenta como falsa alarma explicada. El ajuste propuesto es suprimir el `MEAN_SHIFT` cuando su `_VALID_`/`_COUNT_` de la misma ventana alerta, y no subir el umbral.

**Pendiente de despliegue.** Para que las demás features dejen de usar `uncalibrated_default`, hay que instalar los umbrales candidatos de todas las features que pasaron validación, `select_validated_features(candidate, todas − fallidas)`, y volver a correr el monitoreo de los 16 escenarios contra Snowflake para verificar que clean ya no tiene alertas `deriva_datos` y drift/lote 5 sí.
