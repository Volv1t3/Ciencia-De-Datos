# Identidad y entrega de alertas

## Política implementada

`notification_policy: never_renotify` aplica a la identidad SHA-256 de simulación, escenario, lote, versión, run, métrica y feature. El valor observado, el umbral, la severidad y el ID de ejecución no cambian esa identidad. Un lote o modelo diferente constituye otra evaluación. Los episodios de mantenimiento por SSD pertenecen a otra lógica y no intervienen en este ID.

El worker mantiene `monitoring.sqlite3` dentro de `src/res/operational/simulations/<simulation_id>/`, en el volumen durable ya compartido con Kestra. SQLite serializa las reservas con `BEGIN IMMEDIATE` y confirma con `synchronous=FULL`. No debe usarse este archivo como base distribuida entre hosts. Se debe respaldar con la API de backup de SQLite o con el worker detenido, incluyendo cualquier journal presente. El JSON del último informe no sustituye al historial completo.

El historial registra `detected`, `updated`, `resolved`, `reopened` y `notification_claimed`. Una actualización o reapertura nunca autoriza una segunda notificación. Cada registro conserva primera detección real en UTC, última observación, resolución y reserva de notificación. Los eventos guardan además la fecha lógica de simulación, sin presentarla como fecha de ejecución.

La reserva durable precede a la escritura `monitoring_alert`. Esto garantiza como máximo un intento por ID incluso con dos workers, un reinicio o un fallo después de reservar. No garantiza entrega exactamente una vez: una caída entre reserva y escritura puede dejar el intento sin mensaje físico. El historial conserva el payload y el contexto para investigarlo. No se reintenta automáticamente porque la política solicitada prohíbe reenviar.

La observación se conserva antes de persistir el snapshot en MONITOREO. Solo después de persistirlo se reservan y emiten las notificaciones. Un fallo anterior a la reserva permite reintentar. Un fallo posterior no vuelve a emitir el mismo ID. Los informes se enriquecen y se persisten de nuevo después del intento.

## Informes y MDC

- `alerts`: condiciones actualmente activas, con ID y fechas. Se mantienen aunque ya estén notificadas, para no borrar la deriva del tablero.
- `notifications`: únicamente los IDs emitidos por esa ejecución del informe. Un refresh sin novedades devuelve una lista vacía.
- `alert_lifecycle`: estados activos y resueltos, incluyendo marcas de notificación.
- `context`: las mismas claves identificadoras de MONITOREO: simulación, escenario, lote, versión y run.

Cada warning incorpora esas claves y `alert_id` al MDC, junto con el execution ID, flow y task realmente recibidos de Kestra. `batch_monitored` también conserva el contexto del lote. El comando `all` ejecutado desde `produccion_lotes` deja de atribuirse al flow `monitoreo`.

## Migración sin repetición

Al iniciar por primera vez, el ledger importa silenciosamente los informes existentes de los ocho lotes y ambos escenarios. Como el formato anterior no prueba entrega, se asume conservadoramente que ya fueron notificados. Se registra `legacy_import` y `legacy_notification_assumed=true`. La primera detección queda desconocida cuando no existía en el informe, sin inventar su timestamp. Esto también evita reenvíos al restaurar conservadoramente desde snapshots si se pierde la base. El historial completo anterior no se puede reconstruir desde esos snapshots.

## Verificación

Las pruebas en `tests/test_alert_lifecycle.py` cubren refresh repetido, reinicio, dos workers concurrentes, migración, actualización/resolución/reapertura, fallo después de reservar, identidad por condición y contexto Kestra. El panel CV 16 usa el mismo selector de escenario/lote para media y desviación.

Esta corrección evita notificaciones duplicadas. La selectividad PSI de los controles clean continúa siendo un problema distinto de calibración. En esa corrección inicial no se activó `psi_warning`. La etapa posterior de [calibración PSI](calibracion_psi.md) activa tiers warning/alta y una política validada solo para edad.

## Resultado operacional del 2 de diciembre de 2026

Se reconstruyó el worker con las dependencias existentes y se validaron e importaron los dos flows en Kestra. Dos ejecuciones sucesivas de `monitoreo` sobre el lote 1 de `nov2019_2048ssd_20261202` terminaron en SUCCESS. El ledger importó 1114 identidades históricas, sin crear nuevas reservas ni emitir warnings. Cada escenario conservó sus 32 alertas activas y una lista `notifications` vacía. Los cuatro logs `batch_monitored` contienen el execution ID correcto, flow `monitoreo`, task `monitor_batch`, escenario, lote, versión y run.

La comprobación de Grafana por API y Prometheus confirmó una serie para la media y una para la std al seleccionar clean/lote 1. No se inspeccionó visualmente el render. La entrega de una alerta nueva, su MDC y el comando `all` se verificaron con fixtures aislados, sin fabricar alertas operacionales. Evidencia: [alert_lifecycle_live.json](alert_lifecycle_live.json). La suite final contiene 70 pruebas, tanto en el entorno host como en la imagen CI Python 3.12 sin red.

El historial de transiciones ahora alimenta el feed Prometheus y las anotaciones del tablero. Véase [eventos de monitoreo y entrenamiento](diseno_eventos_monitoreo.md). Las reservas de notificación y las importaciones legacy no generan marcadores de nuevas detecciones.
