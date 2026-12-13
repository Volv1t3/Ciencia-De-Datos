# Ética operativa y resultado de negocio

## Edad observada

Los cortes fijos de 221 y 468 días son los deciles 4 y 8 del entrenamiento histórico del notebook 02 del PSet 3. El CLI puntúa o recupera decisiones con la entrada servida y asigna cada SSD-día al grupo de su edad original. En el escenario de deriva el aumento de 365 días solo afecta el score. Para PR-AUC, precisión, recall y costo se exigen 20 eventos anticipables. Los episodios y eventos de subgrupo se miden dentro de su ventana, por lo que un SSD que cruza un corte puede aparecer en dos grupos. Las tasas de decisión describen SSD-días y el costo usa episodios de 30 días.

| Edad | SSD-días etiquetados | SSD | Eventos | Alerta | Operación normal | Desempeño por evento |
|---|---:|---:|---:|---:|---:|---|
| ≤221 días | 49 | 3 | 1 | 0 % | 100 % | Soporte insuficiente |
| 222–468 días | 70 | 3 | 1 | 0 % | 100 % | Soporte insuficiente |
| >468 días | 543 | 26 | 14 | 2,39 % | 97,61 % | Soporte insuficiente |

La [muestra enriquecida de 32 SSD](subgrupos_32ssd_fixture.json) incluye 16 discos con evento por diseño. El champion exportado v5 dio decisiones positivas solo en el grupo mayor. La observación justifica revisar si la priorización de discos mayores concentra tickets y deja fallas jóvenes sin atención. Con 1, 1 y 14 eventos, el equipo carece de evidencia para aceptar una diferencia de desempeño en la flota o para atribuir un beneficio a sus usuarios. La operación conserva revisión independiente para todos los grupos y usa la auditoría de la cohorte madura antes de ampliar el piloto.

## Responsables y retirada

Según el PSet 1, una falsa alerta ocupa tiempo del equipo de almacenamiento/SRE y puede causar una migración o sustitución innecesaria, con riesgo de latencia para usuarios. Una falla omitida exige respuesta de emergencia a SRE, expone a clientes a interrupciones y traslada a la organización el costo y la responsabilidad por SLA. SRE confirma redundancia, criticidad y repuestos antes de intervenir. SRE revisa semanalmente una muestra de falsas alertas y conserva autoridad sobre el umbral y la retirada.

| Métrica | Umbral | Ventana y soporte | Respuesta |
|---|---|---|---|
| Diferencia de costo modelo − regla | >0 | 2 prefijos maduros consecutivos, ≥20 eventos cada uno y champion reentrenado en servicio | SRE verifica los resultados y activa `FORCE_FALLBACK` con la regla instalada |
| Recall por evento | <5 % | 3 prefijos maduros consecutivos, ≥20 eventos cada uno | Revisar fallas omitidas y horizonte, suspender la expansión del piloto |
| Fracción de edad observada faltante | >5 % | 2 lotes consecutivos, ≥500 filas por lote | Datos comprueba la OBT y detiene el uso del score hasta recuperar cobertura |

`etica.yml` fija estos criterios. El evaluador emite una recomendación y requiere soporte. SRE decide cuándo conmuta el servicio. El respaldo exportable es `regla_R_198`, con puntuación CDF empírica entrenada en el histórico del PSet 3 y umbral sin etiquetas según su presupuesto de CV de 3,460833 alertas por 1.000 SSD-mes. La regla no está exportada ni montada en la API: el respaldo activo es `pset3-dummy-prior`, que emite cero alertas en el punto operativo, y es el que muestra la escena 7 del video. `/modelo`, `/salud` y cada predicción exponen la identidad del respaldo activo.

Se conserva el juicio humano del PSet 1. El resultado de la cohorte (3 alertas, 0 aciertos) y el de noviembre (11,86 % de precisión, 4,24 % de recall por evento del champion) justifican usar cada alerta como ticket de diagnóstico y exigir evidencia adicional antes de programar una migración. SRE mantiene su verificación y añade revisión de fallas omitidas y del volumen por grupo antes de ampliar el piloto.

## ¿Valió la pena actuar?

En la cohorte histórica de 2.048 SSD el champion produjo tres episodios y cero aciertos en ambos escenarios. El costo observado fue superior al de no actuar en 1,87 unidades por 1.000 SSD-mes al octavo lote. La regla está sin datos en ese replay y todavía falta un dictamen live de reentrenamiento. La tabla y la gráfica ejecutadas están en el [notebook 08](../../src/main/notebooks/08_resultado_negocio.ipynb).

La prueba completa de noviembre dio, a k=20, 135,58 para el champion, 138,26 para la regla y 139,30 para no actuar. El ahorro contra no actuar fue 2,7 % a k=20. El champion fue la opción de menor costo para k=12..26 y la regla ganó a partir de k=27. La prueba histórica cubre un modelo de SSD y costos relativos hipotéticos. El replay pequeño tuvo 8–10 eventos anticipables y anomalías de cobertura temporal, con lo que la diferencia entre sus costos y los del ensayo completo no permite estimar el ahorro de un despliegue ni el efecto causal de reentrenar.

Cada fila por lote resta los conteos y la exposición de prefijos consecutivos con el mismo umbral. Se divide por la exposición del lote después de restar, evitando duplicar episodios y eventos. Para la regla, la CDF de entrenamiento puntúa `R_198` desde `SIMULACION_FEATURES`. Se usa un solo umbral calibrado sin consultar el valor de las etiquetas en el prefijo máximo del reporte. Un reentrenamiento aporta un marcador con la diferencia de costo en su holdout y el dictamen. Un challenger rechazado conserva la serie de costos del modelo servido.
