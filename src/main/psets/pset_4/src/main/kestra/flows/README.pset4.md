# Flujos PSet 4

Importar los YAML en Kestra. El montaje del directorio por sí solo no registra flujos. `bronze_ingestion.yml` y `prepare_bronze.py` se heredan de PSet 2.

- `predicciones_replay.yml` persiste transacciones en Snowflake con el worker de ingesta.
- `produccion_lotes.yml` congela el contrato, puntúa ocho lotes, madura etiquetas y llama `monitoreo.yml`. Pasar el nombre del contenedor de ingesta que muestra Compose.
- `monitoreo.yml` persiste las métricas por lote y alimenta el diario de alertas.
- `reentrenamiento.yml` revisa tras éxito de producción, los domingos a las 03:00 en Guayaquil y bajo demanda. Registra la decisión inicial, entrena por SSH en H200 o CPU local, compara y pide dictamen con plazo de 24 horas.

Flujos de demo, usados en el video. Leen evidencia archivada montada en `pset4-retraining-worker` del H200 y no sustituyen a los de producción:

- `alerta_deriva_lote5.yml` (escena 5): muestra el contraste de edad del lote 5 desde `docs/evidencia/psi_live.json` (`/psi.json`) y emite un `WARN` si el escenario drift alerta. En producción: `monitoreo.yml`.
- `revision_reentrenamiento.yml` (escena 6): recalcula la comparación v5 frente a v7 del entrenamiento H200 del 7-12-2026 (`/proof.json`), se pausa en `dictamen` y escribe `comparison.json` y `review.json` en `/reviews`. No mueve aliases. En producción: `reentrenamiento.yml`.

Ambos se reconstruyeron el 13-12-2026 a partir de `demo.py` y de los montajes del worker: el YAML importado a mano en el Kestra del H200 no estaba en el repositorio. `python -m data_demo.manage import` los importa junto con los flujos de datos.

[Preparación H200, parámetros y evidencia](../../../../docs/evidencia/reentrenamiento.md).
