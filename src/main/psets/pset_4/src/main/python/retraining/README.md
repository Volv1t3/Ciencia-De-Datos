# Reentrenamiento y auditoría

- `politica.py` evalúa prefijos maduros. `reentrenar.py decision` registra el disparador o su ausencia y reserva el holdout.
- `ejecutor.py` transporta el mismo JSON a CPU local o al H200. `run.py` conserva marcadores en SQLite. El receptor guarda un resultado por intento.
- `evaluacion.py` aplica presupuesto de CV sin consultar etiquetas para fijar el umbral. `promocion.py` calcula la mejora frente a la variación entre pliegues. `review` persiste el dictamen y usa las transiciones del registro.
- `respaldo.py` exporta la regla R_198. `etica.py` audita subgrupos y recomienda retirada. `negocio.py` calcula costos por prefijo y por incremento.

[Comandos H200 y laptop, límites y evidencia](../../../../docs/evidencia/reentrenamiento.md).
