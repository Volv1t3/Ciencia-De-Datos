# Versionado y registro

Ejercicio 3 de la Semana 13, Sesión 1. Resume cómo se versiona el modelo de predicción de fallas SSD y cómo se vuelve a una versión anterior. El detalle está en [el contrato del modelo](02_contrato_modelo.md) y en [promoción y rollback](evidencia/promocion_y_rollback.md).

## El modelo en el registro

| Dato | Valor |
|---|---|
| Registro | MLflow 3.1.1 del H200 (`http://172.28.230.10:5050`, por túnel en `127.0.0.1:5050`) |
| Nombre | `ssd-failure-modelo` |
| En producción | Alias `champion` en la **versión 5** (XGBoost), run `ee39486d8f394a31898a059488f704eb` |
| Métrica con que llegó | PR-AUC por evento 0,019378 en el test de noviembre de 2019; costo 135,58 por 1.000 SSD-mes a k=20, contra 139,30 de no actuar |
| Umbral servido | `tau_operacion` = 0,835058, leído de la corrida de la versión, nunca fijado en la API |
| Candidato | Alias `challenger` en la versión 7 (reentrenamiento del 7 de diciembre de 2026), no promovido |

La API carga `models:/ssd-failure-modelo@champion` y cada respuesta de `/predecir` lleva `version_modelo` y `run_id`. `/modelo` y `/salud` dicen qué versión está sirviendo y si la última recarga falló. Mover el alias no exige reconstruir la imagen: la API recarga por alias.

## Con qué criterio se mueve el alias

Una versión nueva pasa a `champion` solo si cumple las tres condiciones:

1. **Mejora económica mayor que la variación de la CV.** En la misma ventana madura (30 días de madurez y embargo respecto a ambos entrenamientos), con el mismo k fijado antes de comparar (k=20), `costo(champion) − costo(challenger) > std(d_f)`, la desviación pareada del costo entre los cuatro pliegues. Un empate se rechaza.
2. **Contrato idéntico.** `registry/transitions.py` comprueba en MLflow versión y run, `origen`, `corrida_cv`, fin del entrenamiento, presupuesto de alertas y `tau_operacion`, y exige la misma firma de 419 features.
3. **Dictamen humano.** El flujo de Kestra abre una pausa de hasta 24 horas, aunque la mejora quede por debajo del margen. Sin dictamen favorable, el alias no se mueve.

Quién decide: el equipo de datos propone y SRE (almacenamiento) firma el dictamen. La decisión queda en `decision.json` del ciclo, en las etiquetas de la versión y en el diario del coordinador.

Ejemplo real: el reentrenamiento del 7 de diciembre (v7) mejoró el costo del lote 5 en 9,10, con un margen exigido de 64,48. Quedó como `challenger` con `insufficient_economic_improvement` y `champion` siguió en v5.

## Volver a la versión anterior

1. Identificar la versión anterior y su run en la pestaña **Models** de MLflow.
2. Mover el alias: `MlflowClient().set_registered_model_alias("ssd-failure-modelo", "champion", "<versión>")`. `registry/demonstrate_rollback.py` hace y verifica la secuencia completa.
3. Esperar la recarga de la API, o reiniciar el contenedor, y confirmar en `/modelo` que `version` y `run_id` son los de la versión restaurada.
4. Registrar el motivo en las etiquetas de la versión retirada.

El rollback 5 → 6 → 5 se demostró con un alias aislado, sin mover el `champion` de producción ([evidencia](evidencia/rollback_registry_live.json)).

## Si el servicio no ve el registro

En CI y en el contenedor sin red, la API usa el fixture exportado en `tests/fixtures/`, con su versión y run de procedencia. Si el registro no responde al arrancar, la API no inventa predicciones: responde 503. Si el registro cae después de cargar, sigue sirviendo la versión en memoria y marca `recarga_fallida`. Con `FORCE_FALLBACK`, sirve la regla de respaldo y lo dice en cada respuesta.
