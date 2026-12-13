# Regla económica de promoción, rollback y trazabilidad

## Integración

La rama `master` se avanzó mediante fast-forward de `2449a43` a `37d69c69ea11d583d63817835d768b6d70ef657e`. Se conservaron los cambios locales anteriores. El commit aporta costos por fold y resúmenes para 11 modelos, cuatro folds y k=1..50. Los 550 grupos se validaron con std muestral y la fórmula económica. El CSV completo se empaqueta como recurso inmutable en `src/res/config/registry/`, con SHA-256 y un mapping revisado de perfiles a run IDs CV, contrastado con origen/corrida_cv de las versiones finales de MLflow. El CSV no incluye run IDs: ese vínculo es configuración revisada según el protocolo del exportador, no una prueba embebida en el archivo.

Estos CSV resuelven la ausencia de variación económica. No son predicciones por observación y no resuelven por sí mismos la reconstrucción de ventanas técnicas de PR-AUC.

## Regla implementada

Costo por 1000 SSD-mes:

`C = 1000 * [(alertas − aciertos) + k * (eventos − aciertos)] / exposición`.

`k` debe fijarse explícitamente antes de la comparación, según el costo de una falla perdida relativo a una alerta inútil. No se selecciona probando qué k permite promover. No se usa desviación de PR-AUC ni de una métrica con unidades distintas.

Para cada fold compartido, `d_f = C_f(champion) − C_f(challenger)`. El margen es `std(d_f, ddof=1)`. La promoción requiere estrictamente:

`C_ventana(champion) − C_ventana(challenger) > std(d_f, ddof=1)`.

Ambos costos de ventana deben proceder de la misma población etiquetada, fechas, snapshot y k, con 30 días de madurez y embargo respecto a ambos entrenamientos. Los eventos y exposición deben coincidir. Un empate o una mejora igual al margen se rechazan. La variación pareada descuenta cambios compartidos de dificultad entre folds en lugar de confundirlos con la diferencia entre modelos. Cuatro folds proporcionan un margen descriptivo, no una garantía de significación estadística.

Si un nuevo ajuste reutiliza exactamente el mismo perfil histórico CV que el champion, restar el CSV de sí mismo daría artificialmente varianza cero. En ese caso el margen es la std del **costo del champion**, conservando variación económica real. Un challenger con nueva CV requerirá su referencia propia verificada antes de incorporarlo a este registro.

Ejemplo ilustrativo, k=20: XGBoost optimizado frente a bosque optimizado tiene diferencias CV `[-1.6760, -0.2977, 0.5721, 1.5321]`, mejora CV media `0.032616` y std pareada **1.362327 unidades de costo/1000 SSD-mes**. Por tanto una comparación válida de ventana debe mejorar el costo en más de 1.362327. Esto no elige k=20 como política del negocio ni autoriza promoción con el promedio CV solo.

## Alineación de la política de decisión

El CSV evalúa presupuestos de alerta por k elegidos en OOF. El evaluador `retraining/evaluacion.py` aplica esos mismos presupuestos a scores de una ventana madura, busca el umbral **sin usar labels** y después calcula episodios, aciertos y costo con las funciones de PSet 3. No se compara ese margen indiscriminadamente contra los costos de un umbral fijo distinto.

Antes de mover el alias, `registry/transitions.py` verifica en MLflow: versión/run, `origen`, `corrida_cv`, fin del entrenamiento, presupuesto registrado y `tau_operacion`. Para el challenger se exige igualdad del umbral evaluado y el registrado para servicio. Para el champion se exige un umbral registrado válido.

La evaluación consume scores reales de ambos modelos sobre una ventana compartida. Los agregados CV no contienen esos scores ni una evaluación nueva del challenger sobre el replay. La simulación actual puntúa el champion y su escenario alterado: ese escenario **no es** un challenger registrado y no sirve para promocionar otro modelo.

## Operación

Consulta de variación, sin acceso ni mutación del registro:

```sh
PYTHONPATH=src/main/python python3 -m registry.cli cv-summary \
  --champion-model xgboost_optimizado --challenger-model bosque_optimizado --k 20
```

Preparar cada evaluación a partir de scores CSV/Parquet con columnas `SSD_KEY, OBSERVATION_DATE, DAYS_TO_FAILURE, TARGET_30D, score`:

```sh
PYTHONPATH=src/main/python python3 -m registry.cli evaluate \
  --scores /ruta/champion_scores.parquet --metadata /ruta/champion_metadata.json \
  --k 20 --output /ruta/champion_evaluation.json
```

Metadata requerida: `model_name`, `version` (string), `run_id`, `cv_model`, `dataset_sha256` del snapshot común, `window_start`, `window_end`, `as_of` y `training_end`. Se calculan filas, exposición, hash de identificadores/fechas/labels, presupuesto, umbral, episodios y costo. No usar una muestra estratificada sin corrección de pesos como si fuera la población operacional. El plan compara hashes y conteos, no solo fechas.

```sh
PYTHONPATH=src/main/python python3 -m registry.cli plan \
  --champion /ruta/champion_evaluation.json --challenger /ruta/challenger_evaluation.json
```

`plan` no mueve aliases. La acción explícita `registry.cli promote` usa los mismos dos archivos, vuelve a ejecutar el gate y contrasta el registro live. Una evaluación rechazada no cambia el alias. La pausa y el dictamen del flujo §7 se probaron con un registro SQLite y datos sintéticos. La promoción del champion de producción sigue pendiente del ciclo en vivo.

Las transiciones conservan intent y resultado en `src/res/operational/registry/transitions.jsonl`, con UUID, UTC, versión anterior, destino, run y decisión económica. El journal se sincroniza y las escrituras se serializan. MLflow sigue siendo la fuente de verdad de la versión actual. Se comprueba la versión esperada antes del cambio y se verifica read-back. Si se pierde la respuesta pero el registro confirma el destino, el evento se marca confirmado. Si ni siquiera puede verificarse el registro, se conserva `unconfirmed` y debe reconciliarse antes de otra operación. El lock local no proporciona compare-and-swap contra operadores externos de MLflow.

Rollback usa la versión anterior realmente registrada en el journal, no `versión−1`:

```sh
PYTHONPATH=src/main/python python3 -m registry.cli rollback \
  --model ssd-failure-modelo --alias champion --expected-version VERSION_ACTUAL
```

En el worker, las rutas son `/app/registry-config` y `/workspace/registry`. `MLFLOW_REGISTRY_URI` apunta al servidor remoto mediante el forwarding configurado. Después de mover el alias, comprobar `/modelo`, `/salud` y una predicción. El loader conserva el snapshot anterior si una recarga falla. Promover una versión no reconstruye la imagen y tampoco garantiza por sí solo que la API haya logrado cargarla.

## Demostración live

Se utilizó el alias aislado `pset4_rollback_demo_20261202` y una instancia de la **misma imagen API** en `127.0.0.1:18000`, para no interrumpir el replay fijado a producción v5. Se verificaron `/modelo` y una predicción real en la secuencia **5 → 6 → 5**. La vuelta a 5 la ejecutó el método de rollback sobre el historial durable. El hash de imagen y el contenedor se mantuvieron iguales. El alias de producción `champion` permaneció en v5.

`rollback_registry_live.json` conserva respuestas, IDs de predicción, runs, transiciones y hashes de imagen. El alias demo no constituye una promoción económica del challenger. Se retira la instancia temporal después de verificar la auditoría.

## Trazabilidad en Snowflake

`PREDICCIONES.VERSION_MODELO` y `RUN_ID` son NOT NULL. PREDICCIONES deduplica por inputs y conserva el primer generador de ese input. Por eso, repetir un mismo input con varias versiones no crea una fila PREDICCIONES nueva por versión. **CLASIFICACIONES** conserva cada UUID y su versión/run propios. `AUDITORIA_CLASIFICACIONES` une esos eventos con sus inputs, sin sustituir la versión de la decisión por la del primer registro deduplicado.

El demo repite el mismo input para comprobar precisamente ese caso. La prueba de trazabilidad compara los tres IDs y sus versiones 5/6/5 en CLASIFICACIONES y verifica que cada fila PREDICCIONES tenga versión/run. No se reescriben registros antiguos durante el rollback.

Para resolver una escritura de alias sin confirmación, `registry.cli reconcile --model ... --alias ...` consulta el registro y marca committed si coincide con el destino, aborted si permanece en el origen o conflict si no coincide con ninguno. Una transición sin resolver bloquea nuevos cambios de ese alias. La reconciliación no mueve el alias.

La demostración es reproducible desde el host, con Docker CLI disponible y cwd PSet 4, mediante `registry.demonstrate_rollback`. El input puede indicarse con `--input-file` y el historial con `REGISTRY_STATE_DIR`. Primero crear el alias aislado apuntando a 5 mediante el cliente MLflow y arrancar una instancia de la imagen API con `MODEL_URI=models:/ssd-failure-modelo@ALIAS_DEMO`, `MODEL_REFRESH_SECONDS=2` y puerto loopback distinto. Después:

```sh
PYTHONPATH=src/main/python python3 -m registry.demonstrate_rollback \
  --alias pset4_rollback_demo_20261202 --api-url http://127.0.0.1:18000 \
  --container pset4-registry-rollback-demo
```

El script rechaza aliases fuera del prefijo demo, exige que `/modelo` sirva ese alias y restaura el origen incluso si falla una verificación intermedia. Conserva las respuestas e imagen en el JSON de evidencia. No se utiliza como bypass del gate de promoción de producción.

## Validación final

58 pruebas pasan en host y en imagen Linux Python 3.12 con `--network none`. Incluyen reglas de mejora/rechazo, frontera estricta del margen, cohortes/labels/políticas incompatibles, costos desde scores reales de fixture, origen CV y threshold de serving, versiones obsoletas, intent/commit durable, reconciliación y rollback. El CLI de variación se ejecutó también en el worker real. Compose y `git diff --check` pasan. La auditoría Snowflake de los tres IDs del demo confirmó versiones/runs 5/6/5 y cero filas PREDICCIONES sin versión/run. Se retiró la API temporal y el champion de producción permanece en 5.

Estos costos heredan la partición CV original, incluido el problema del embargo de julio identificado previamente. Esta implementación no reentrena ni corrige ese protocolo. Tampoco se interpreta el replay de drift como una evaluación de un challenger registrado.

## Promoción después de reentrenar

La comparación usa el mismo holdout y el presupuesto CV registrado de cada perfil. En un ajuste del mismo perfil se usa la desviación del costo del champion en CV como margen. El challenger registra el τ calibrado sin etiquetas en el holdout y el gate exige igualdad con el τ de su evaluación. Para el champion, el gate verifica presupuesto, versión, run, corte y linaje. Su τ original proviene del noviembre completo. Su costo al τ servido queda en `champion_serving`, mientras el gate compara los costos calibrados por presupuesto.

El paso de entrenamiento mueve `challenger` mediante el diario. Una revisión aprobada y económicamente elegible mueve `champion`. El rechazo y el vencimiento de la pausa se registran junto a la comparación.
