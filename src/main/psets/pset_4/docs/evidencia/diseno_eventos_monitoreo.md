# Eventos de monitoreo y entrenamiento

Estado: feed Prometheus y anotaciones implementados para §6.4. El entrenamiento completo de §7 sigue pendiente y su plantilla Kestra permanece deshabilitada.

## Fuente durable y dos relojes

`pset4_batch_alerts` conserva el conteo de condiciones activas. Las anotaciones ya no lo utilizan como fuente. `monitoreo/events.py` lee el historial SQLite en modo read-only, sin crear bases ni cambiar estados, y publica `pset4_event_timestamp_seconds`. El valor es la fecha real UTC del evento en segundos Unix. Los timestamps de las muestras de Prometheus siguen siendo los de cada scrape. No se insertan muestras retroactivas.

Cada evento tiene una serie identificada por `event_id`, `kind`, simulación, escenario, lote, alert ID, versión/run del modelo desencadenante, execution/flow/task de Kestra, training execution/run cuando correspondan, fecha lógica y feature/métrica/severidad. Los valores observados y mensajes completos permanecen en el ledger para no convertirlos en labels variables. El exporter sigue limitado a una simulación seleccionada.

El lector incluye `alert.detected`, `alert.updated`, `alert.resolved` y `alert.reopened`. Excluye `legacy_import` y `notification_claimed`: importar un informe o reservar una entrega no equivale a detectar otra alerta. Una actualización sí es una transición nueva, con otro event ID, pero no vuelve a notificar el alert ID.

`occurred_at` determina la posición de cada marcador. `logical_at` conserva la fecha de simulación en el texto. Un evento ejecutado en diciembre no se desplaza a noviembre porque corresponda a un lote de noviembre.

## Prometheus y Grafana 11.6

El dashboard `batch-monitoring.json` incluye un selector de simulación y dos consultas de anotaciones, una para alertas y otra para entrenamientos. Ambas filtran por simulación, escenario y lote. Los entrenamientos sin escenario/lote se consideran globales dentro de esa simulación y aparecen con cualquier selección de lote.

La consulta filtra el **valor del timestamp** por `${__from}/1000` y `${__to}/1000`, multiplica por 1000 y activa `useValueForTime`. En Grafana 11.6 ese campo utiliza directamente milisegundos, como confirma el [código de la versión instalada](https://github.com/grafana/grafana/blob/v11.6.0/packages/grafana-prometheus/src/datasource.ts#L518-L598). Los [globales de Grafana](https://grafana.com/docs/grafana/latest/dashboards/variables/add-template-variables/#__from-and-__to) proporcionan el intervalo seleccionado en milisegundos.

Los puntos de la misma serie conservan idéntico timestamp de valor, y el procesador de anotaciones de esa versión los agrupa en un único punto, con inicio y fin iguales. Otro event ID es otra serie y produce otra marca, aunque suceda en el mismo instante. No hay llamadas al API de escritura de anotaciones ni una segunda cola de entregas a Grafana.

La persistencia tiene dos niveles: SQLite conserva el historial completo del productor y el volumen de Prometheus conserva las muestras durante los 90 días configurados. El exporter vuelve a exponer los IDs y timestamps originales tras reiniciarse. Un rango histórico solo puede consultar muestras que Prometheus haya scrapeado y conservado durante ese rango. El feed no reconstruye muestras anteriores a su primer scrape ni fuera de la retención de Prometheus. Para investigar eventos fuera de esa disponibilidad se consulta el ledger o se diseña un backfill explícito. La retención del ledger y su backup se gestionan por separado.

La cardinalidad crece con los eventos de la simulación seleccionada, no con solicitudes de API ni scrapes. No se exponen entradas del modelo ni payloads completos como labels. Esta solución corresponde al replay acotado del proyecto. Una operación continua de larga duración debe definir archivado y límites de exportación sin borrar la fuente de auditoría.

## Productor para entrenamientos reales

`retraining/events.py` ofrece `TrainingJournal.run()`. `python -m retraining.run` lo conecta con Kestra y ejecuta el comando de entrenamiento como subprocess, sin shell. Registra `training.started` antes del intento y `training.completed` o `training.failed` al conocer el resultado. Un fallo al iniciar el proceso también termina el intento como fallido.

El `attempt-id` identifica un intento real. Un retry del mismo comando e ID devuelve el exit code almacenado sin entrenar otra vez ni crear más eventos. Cambiar el comando o la política con ese ID se rechaza. Un proceso muerto sin registrar resultado deja el intento en estado running. No se reinicia silenciosamente: requiere investigar y usar otro ID para un nuevo intento. Cada intento real nuevo debe recibir su propio ID estable, incluso dentro de la misma ejecución Kestra.

La versión y `run_id` del manifest identifican el modelo que desencadenó el entrenamiento. `training_run_id` identifica el nuevo run. Se puede proporcionar mediante `--training-run-id` si ya está creado o mediante `--run-metadata`, un JSON producido por el trainer con `{"run_id":"<nuevo-run-real>"}`. El archivo de salida debe ser nuevo y exclusivo de ese intento, para no asociar un run antiguo por accidente. En este segundo caso el evento started no inventa el run futuro y el terminal lo incorpora cuando se conoce. Si el archivo falta o es inválido, el resultado real del proceso se conserva y el historial terminal registra `metadata_error`, sin fabricar un run ni afirmar un fallo de entrenamiento inexistente.

Ejemplo para la futura tarea Kestra, una vez definido su comando real:

```sh
python -m retraining.run \
  --attempt-id "$TRAINING_ATTEMPT_ID" \
  --scenario clean --batch-id "$SIMULATION_BATCH_ID" \
  --logical-at "$SIMULATION_LOGICAL_DATE" \
  --run-metadata /workspace/training/new-run.json \
  -- python /workspace/training/train.py
```

La tarea debe pasar `SIMULATION_ID`, `SIMULATIONS_DIR` y `KESTRA_EXECUTION_ID/FLOW_ID/TASK_ID`. El manifest de la simulación debe existir. El comando mostrado es una interfaz de integración, no un trainer implementado por esta corrección. No se ha ejecutado entrenamiento real ni activado el flow de §7. Promociones y rollbacks conservan su journal propio y no producen eventos de entrenamiento.

## Verificación reproducible

`tests/test_monitoring_events.py` prueba refresh sin eventos nuevos, resolución, exclusión de migraciones, lectura sin escrituras, aislamiento por simulación, procesos reales de fixture con salida 0/no cero, fallo de lanzamiento, reinicio del journal, intentos interrumpidos, reutilización inválida de IDs y vinculación tardía del run MLflow.

La prueba explícita de transporte crea un exporter y Prometheus temporales, junto con un datasource temporal de Grafana, separados de las fuentes operacionales:

```sh
PYTHONPATH=src/main/python python tests/integration/verify_event_transport.py
```

Requiere el stack local, las imágenes construidas, las dependencias del proyecto y Node con soporte para quitar tipos TypeScript. Consulta el backend real de Grafana y ejecuta su transformador oficial de la versión 11.6 sobre la respuesta recibida. Elimina el datasource y contenedores temporales al terminar. Los resultados de fixture se guardan por separado en `event_transport_fixture.json`. No se añaden alertas ni entrenamientos ficticios a la simulación operacional.

## Resultado de esta implementación

La suite completa pasó 84 pruebas en el entorno local y 84 en la imagen CI Python 3.12 con red deshabilitada. El transporte aislado produjo cuatro eventos y cuatro marcadores puntuales, incluso tras scrapes repetidos y reiniciar el exporter. Sus tiempos coinciden con los timestamps originales en milisegundos. Se consultó el backend real y se ejecutó el transformador de Grafana 11.6, sin inspección visual del render.

La comprobación operacional confirmó scrape up=1, las dos fuentes de anotaciones provisionadas y las 1114 condiciones activas anteriores. El feed de eventos operacional permanece vacío porque el historial existente contiene solamente 1114 importaciones legacy y ningún entrenamiento ejecutado. Esto evita presentar la instalación como una detección nueva. Se retiraron los contenedores y el datasource de fixture después de verificar el transporte.

Evidencia: [transporte aislado](event_transport_fixture.json) y [estado operacional](event_feed_live.json). No se modificaron `psi_warning`, `psi_alert` ni las reglas de calibración.
