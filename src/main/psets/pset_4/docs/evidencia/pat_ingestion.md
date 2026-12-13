# Autenticación PAT en la ingesta heredada

## Causa y corrección

La ejecución Bronze `7O96yiAuREIytzmATSN6bL` falló en `create_csv_file_format` porque sus nueve tareas JDBC leían `secret('SNOWFLAKE_PASSWORD')`. La comprobación de configuración confirmó, sin imprimir valores, que ese secreto era el password humano y no el PAT configurado en `SNOWFLAKE_EDA_PAT`.

El helper Spark ya prefería el PAT. Esa actualización no se había propagado a la ingesta JDBC ni a los passwords de conexión de dbt/Snowpark Connect. No era necesario añadir un TOTP al flow ni desactivar MFA.

Se corrigieron PSet 2 y PSet 4:

- Bronze usa `secret('SNOWFLAKE_PAT')` en todas sus tareas JDBC.
- Compose entrega a Kestra `SECRET_SNOWFLAKE_PAT`, que es base64 del mismo token_secret configurado en `SNOWFLAKE_EDA_PAT`.
- dbt y Snowpark Connect prefieren `SNOWFLAKE_EDA_PAT` en su campo password, con fallback al password en entornos sin PAT.
- Los `.env` privados existentes recibieron la copia base64 del PAT ya configurado, sin imprimir ni versionar valores. Las plantillas contienen solamente placeholders.
- `verificar_snowflake.yml` comprueba la conexión JDBC con `SELECT 1 AS AUTH_OK`. No contiene DDL ni carga datos.

El nombre del token, por ejemplo `CDATOS_SPARK_SNOWFLAKE_ACCESS`, identifica el objeto en Snowflake. La credencial es su token_secret. [Snowflake documenta el uso del PAT como password](https://docs.snowflake.com/en/user-guide/programmatic-access-tokens#using-a-programmatic-access-token-as-a-password).

## Verificación del 12 de diciembre de 2026

Se recrearon Kestra, dbt-ui-backend y snowpark-connect de PSet4 para aplicar las variables nuevas. Se validaron e importaron los flows actualizados. El PSet2 local recibió los cambios de archivos, preservando la modificación previa de su imagen MLflow, pero no se levantó ni recreó su topología.

- JDBC Kestra: ejecución `3moOtWkTTlZ3MjLvTQoUyT`, estado SUCCESS, resultado `AUTH_OK=1`.
- dbt: `dbt debug --connection`, exit code 0.
- Spark: la misma función `create_spark_session(load_config(), ...)` del job OBT ejecutó SELECT 1 y cerró la sesión.
- Comparación de credenciales en memoria: PAT configurado = secreto PAT decodificado = password efectivo de dbt = password efectivo de Snowpark Connect, en ambos proyectos.

La suite offline completa pasó 104 tests, incluidos los contratos de selección de PAT.

No se ejecutó la ingesta completa ni se reconstruyeron tablas para esta verificación. Las pruebas demuestran autenticación y conectividad, no todos los permisos DDL/PUT/MERGE ni éxito del backfill completo.

## Uso posterior

Arrancar una ejecución nueva de `datos_end_to_end`. No reanudar la revisión antigua de Bronze que todavía captura el secreto de password anterior.

Al rotar el PAT, actualizar tanto `SNOWFLAKE_EDA_PAT` como su copia base64 `SECRET_SNOWFLAKE_PAT` y recrear los contenedores para que reciban el cambio. Reimportar YAML cuando cambie la definición del flow. Los archivos montados por sí solos no cambian una revisión ya registrada.

`python3 src/main/python/data_demo/manage.py import` importa también el diagnóstico `verificar_snowflake` en PSet4. En PSet2, importar `src/main/kestra/flows/verificar_snowflake.yml` en su namespace original si se quiere repetir el diagnóstico con su propia infraestructura.
