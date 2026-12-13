# Flujos PSet 4

Importar los YAML en Kestra. El montaje del directorio por sí solo no registra flujos. `bronze_ingestion.yml` y `prepare_bronze.py` se heredan de PSet 2.

- `predicciones_replay.yml` persiste transacciones en Snowflake con el worker de ingesta.
- `produccion_lotes.yml` congela el contrato, puntúa ocho lotes, madura etiquetas y llama `monitoreo.yml`. Pasar el nombre del contenedor de ingesta que muestra Compose.
- `monitoreo.yml` persiste las métricas por lote y alimenta el diario de alertas.
- `reentrenamiento.yml` revisa tras éxito de producción, los domingos a las 03:00 en Guayaquil y bajo demanda. Registra la decisión inicial, entrena por SSH en H200 o CPU local, compara y pide dictamen con plazo de 24 horas.

[Preparación H200, parámetros y evidencia](../../../../docs/evidencia/reentrenamiento.md).
