# Criterio de retirada

Ejercicio 3 de la Semana 15, Sesión 1. Las condiciones están configuradas en `src/res/config/retraining/etica.yml` y las evalúa `retraining/etica.py`, que emite una recomendación: no apaga nada solo. El contexto ético y de negocio está en [ética y resultado de negocio](evidencia/etica_y_negocio.md).

## Qué reemplaza al modelo

Si el modelo se apaga, la API pasa al respaldo con `FORCE_FALLBACK`: la regla `regla_R_198`, que puntúa el atributo SMART 198 (sectores incorregibles) con su CDF empírica del entrenamiento del PSet 3 y alerta con un umbral sin etiquetas, fijado al presupuesto de CV (3,46 alertas por 1.000 SSD-mes). `/modelo`, `/salud` y cada predicción dicen que se está sirviendo el respaldo.

Qué pierde SRE mientras tanto: en la prueba completa de noviembre la regla costó 138,26 por 1.000 SSD-mes, contra 135,58 del modelo y 139,30 de no actuar (k=20). Es casi lo mismo que no actuar, y solo mira un atributo: deja de priorizar los discos cuya falla anuncian otras señales. Mientras la CDF de R_198 no esté exportada, el respaldo distribuido es `pset3-dummy-prior`, que no emite alertas: apagar el modelo hoy equivale a no actuar.

## Las condiciones

| Condición | Respuesta | Métrica (ya registrada) | Umbral | Períodos seguidos | Por qué ese número |
|---|---|---|---|---|---|
| El modelo cuesta más que la regla | **Retirar** (`FORCE_FALLBACK` con la regla) | `diferencia_costo_vs_regla`, costo por 1.000 SSD-mes a k=20 | > 0 | 2 prefijos maduros, ≥20 eventos cada uno, con el champion reentrenado en servicio | Uno solo puede ser ruido de pocos eventos; dos seguidos, con el modelo ya reentrenado, dicen que reentrenar no alcanzó |
| Casi no detecta fallas | **Ajustar** (suspender la expansión del piloto, revisar horizonte y casos omitidos) | `recall_evento` | < 5 % | 3 prefijos maduros, ≥20 eventos cada uno | El recall de noviembre ya es 4,24 %: se piden tres para no reaccionar a la variación de un recall tan bajo |
| Falta la edad del disco | **Retirar el score** hasta recuperar cobertura | `fraccion_edad_faltante` | > 5 % | 2 lotes, ≥500 filas cada uno | La edad define los grupos de la auditoría y es la única feature con deriva calibrada; sin ella no se puede auditar ni vigilar el score, y dos lotes separan un hueco puntual de un problema del pipeline |
| Deriva de datos de la edad | **Revisar** (diagnóstico de entradas, no reentrenar solo por esto) | PSI residual de `DAYS_SINCE_FIRST_SEEN` | > 0,25 | 1 lote | Calibrado en 16 ventanas normales (máximo 0,048), ver [monitoreo](monitoreo.md) |
| Costo servido peor que no actuar | **Ajustar** (disparar reentrenamiento) | Costo servido contra `1.000 × k × eventos / exposición` | Mayor | 2 prefijos maduros, ≥20 eventos | La política de reentrenamiento (`politica.yml`) |

## Condición por grupo

El grupo es la **edad observada del disco**, con cortes en 221 y 468 días (deciles 4 y 8 del entrenamiento): un error del modelo no cae igual sobre un disco nuevo que sobre uno viejo. En la muestra enriquecida de 32 SSD, el champion solo alertó en el grupo de más de 468 días (2,39 % de alertas, 0 % en los otros dos). Si eso se confirma en la flota, los discos jóvenes que fallan quedan sin ticket, y sus usuarios absorben la interrupción.

- **Métrica desagregada:** recall y costo por evento en cada grupo de edad, y la tasa de alertas por grupo.
- **Mínimo para juzgar:** 20 eventos anticipables por grupo (`min_eventos`). Con 1, 1 y 14 eventos en la muestra, todavía no se puede afirmar una diferencia.
- **Respuesta (propuesta, todavía no configurada en `etica.yml`):** revisar. Si con soporte suficiente un grupo tiene recall menor que la mitad del total, SRE revisa a mano las fallas omitidas de ese grupo y el equipo de datos evalúa un umbral o un reentrenamiento que lo cubra, antes de ampliar el piloto.

## Qué riesgo justifica cada condición

- **Costo frente a la regla:** operativo. Si el modelo cuesta más que una regla simple, sus falsas alertas ocupan a SRE y pueden causar migraciones innecesarias sin evitar más fallas.
- **Recall bajo:** operativo y ético. Cada falla omitida es una respuesta de emergencia y una interrupción para clientes que no saben que existe el modelo y no pueden reclamarle.
- **Edad faltante:** operativo. Un score calculado sin su feature principal se ve normal y no lo es.
- **Grupo de edad:** ético. El error se concentra en un tipo de disco y, por él, en los usuarios que dependen de esos discos.

## Quién decide y quién se entera

| Respuesta | Decide | Se entera |
|---|---|---|
| Revisar | Equipo de datos | SRE, por la anotación en Grafana y el registro de alertas |
| Ajustar | Equipo de datos propone; SRE aprueba el dictamen de reentrenamiento | SRE y responsables del piloto |
| Retirar | SRE activa `FORCE_FALLBACK` después de verificar los números | Equipo de datos, operaciones de almacenamiento y quien consume los tickets |

Para volver a producción, una versión nueva tiene que superar la regla de promoción de [versionado y registro](versionado_registro.md): mejora económica en una ventana madura mayor que la variación pareada de la CV, el mismo contrato de 419 features y el dictamen favorable de SRE. Además tiene que cumplir de nuevo las condiciones de esta tabla en su primer prefijo maduro.

## Lo que el criterio no ve

- **Un cambio en cómo se registran las fallas.** Si cambia la definición de reemplazo o se registran tarde, el target cambia y las métricas por evento se mueven sin que el modelo haya cambiado, o al revés.
- **Una deriva conceptual lenta.** Si empeora de a poco, con menos de 20 eventos por prefijo, ninguna condición tiene soporte y la racha nunca se completa.
- **Discos de otro modelo.** El modelo se entrenó solo con MC1. Un disco de otro modelo cuyos valores caigan dentro de los rangos de dominio de MC1 pasaría la validación de la API y recibiría un score sin que ninguna condición lo marque.
