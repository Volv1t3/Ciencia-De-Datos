# Flujos PSet 4

`bronze_ingestion.yml` y `prepare_bronze.py` se heredan de PSet 2. Importar el YAML desde la UI de Kestra; montar el directorio no lo registra automaticamente.

Los tres `.yml.example` reservan los nombres exigidos. Son plantillas deshabilitadas, incompletas y NO importables como implementaciones. Convertir a `.yml` solo al conectar las tareas Python reales y validarlas. `reentrenamiento` necesita tanto calendario como disparo por desempeño y una pausa de aprobación antes de mover `champion`.

`predicciones_replay.yml` está implementado: ensure_tables -> ingest_transactions en el servicio independiente transactions-ingestion, con schedule de 5 minutos y MDC persistido. El API solo publica documentos durables. Ver docs/evidencia/separacion_api_kestra.md.

## Datos end-to-end

`datos_end_to_end.yml` coordina `bronze_ingestion` en namespace PSet4, dbt completo y el job MC1 en `snowpark-connect`. El bind `/usr/data/landing` apunta al raw de PSet2. `python3 src/main/python/data_demo/manage.py run` valida/importa ambos flows y crea una ejecución padre. Ver [guía de demo](../../../../docs/06_demo_datos.md).

## Autenticación Snowflake

Bronze usa `secret('SNOWFLAKE_PAT')`, no el password humano. `SECRET_SNOWFLAKE_PAT` debe contener en base64 el mismo token_secret de `SNOWFLAKE_EDA_PAT`. `verificar_snowflake.yml` prueba esa conexión JDBC con SELECT 1, sin ingesta ni DDL. Tras cambiar `.env`, recrear Kestra para aplicar los secretos nuevos e importar el flow actualizado.
