# Model Registry

`client.py` consulta metadata y aliases de MLflow. `transitions.py` aplica cambios con versión esperada, journal durable y rollback a la versión previa real. `cli.py` evalúa scores, calcula planes, promueve tras el gate y revierte/reconcilia transiciones. Los scripts de extracción de fixtures se conservan.

Referencia económica revisada en `src/res/config/registry`, historial en `src/res/operational/registry`. El registro remoto sigue siendo la fuente de verdad. Operación y prueba live en `docs/evidencia/promocion_y_rollback.md`.
