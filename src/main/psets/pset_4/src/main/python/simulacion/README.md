# Simulación histórica

`batches.py` define el holdout de noviembre y la liberación de targets a los 30 días. `queries.py` comparte la consulta causal de features con el notebook Spark. `drift.py` define la alteración de edad exclusivamente en el lote 5.

`repository.py` conserva features, lotes y evaluaciones en Snowflake. `client.py` solo invoca la API con versión/run fijados. `runner.py` aplica el reloj, la recuperación de predicciones y la madurez. `metrics.py` reutiliza las funciones por evento de PSet 3 sobre prefijos maduros. `storage.py` publica manifiestos durables. `cli.py` es el punto de entrada del worker Kestra.

El flujo `produccion_lotes.yml` ejecuta init → ocho veces predict/ingest/evaluate → finish. La API conserva la responsabilidad exclusiva de publicar JSONL. Ver `docs/evidencia/simulacion_produccion.md` para operación, datos y límites. No incluye alertas ni reentrenamiento.
