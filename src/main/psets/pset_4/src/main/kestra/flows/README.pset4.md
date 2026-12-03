# Flujos PSet 4

`bronze_ingestion.yml` y `prepare_bronze.py` se heredan de PSet 2. Importar el YAML desde la UI de Kestra; montar el directorio no lo registra automaticamente.

Los tres `.yml.example` reservan los nombres exigidos. Son plantillas deshabilitadas, incompletas y NO importables como implementaciones. Convertir a `.yml` solo al conectar las tareas Python reales y validarlas. `reentrenamiento` necesita tanto calendario como disparo por desempeño y una pausa de aprobación antes de mover `champion`.

`predicciones_replay.yml` está implementado: ensure_tables -> ingest_transactions en el servicio independiente transactions-ingestion, con schedule de 5 minutos y MDC persistido. El API solo publica documentos durables. Ver docs/evidencia/separacion_api_kestra.md.
