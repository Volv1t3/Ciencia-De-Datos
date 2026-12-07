# Model Registry

`client.py` consulta metadata y aliases de MLflow. `transitions.py` aplica cambios con versión esperada, journal durable y rollback a la versión previa real. `cli.py` evalúa scores, calcula planes, promueve tras el gate y revierte/reconcilia transiciones. Los scripts de extracción de fixtures se conservan.

Referencia económica revisada en `src/res/config/registry`, historial en `src/res/operational/registry`. El registro remoto sigue siendo la fuente de verdad. Operación y prueba live en `docs/evidencia/promocion_y_rollback.md`.

El coordinador usa `stage_challenger` para publicar una versión ajustada y el diario de transiciones para que reintentar un dictamen conserve su efecto original. El gate verifica procedencia, presupuesto y holdout compartido para ambos modelos. Exige que el challenger tenga su umbral de evaluación registrado para servir. El champion aporta también su costo de diagnóstico al umbral actualmente servido.
