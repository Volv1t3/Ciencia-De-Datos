# Demo de datos: PSet 2 → Kestra PSet 4 → dbt → Snowpark Connect

El PDF exige en la página 8 una ejecución de ingesta hasta la OBT usando Kestra, dbt y Spark. El flow `ssd_failure_prediction.pset4.datos_end_to_end` ejecuta esa cadena desde una sola ejecución padre. No entrena modelos ni modifica el Model Registry.

## Qué ejecuta el runner

```text
verificar archivos y runtimes
  → bronze_ingestion(failure_labels)
  → bronze_ingestion(smart_2018)
  → bronze_ingestion(smart_2019)
  → dbt deps + dbt build, proyecto completo y tests
  → build_mc1_obt.py en snowpark-connect
  → validación de staging RN/R/N, publicación y auditoría
```

Los tres subflows esperan su finalización y transmiten fallos al padre. Un fallo de dbt impide iniciar Spark. No se añaden retries automáticos alrededor del rebuild completo de dbt o Spark. Bronze conserva sus retries y reconciliación heredados.

El servicio `snowpark-connect` usa la imagen local `pset_2-snowpark-connect:latest`. El job emplea las APIs Spark y Snowpark Connect para ejecutar el procesamiento pesado en Snowflake, con `SNOWFLAKE_WAREHOUSE_HIGH_COMPUTE`. No se sustituye por el contenedor Spark 4/Jupyter, que tiene otra responsabilidad.

## 1. Directorio, datos y configuración

Ejecutar los comandos siguientes desde `src/main/psets/pset_4`:

```sh
cd /Users/santiagoarellano/Documents/Projects/Ciencia-De-Datos/src/main/psets/pset_4
```

Mantener el `.env` privado existente en `src/res/env/.env`. Si se prepara otro equipo, copiar primero `.env.example` y completar sus placeholders. No reemplazar el `.env` que ya contiene credenciales válidas.

El nuevo valor por defecto es:

```dotenv
PSET2_RAW_DIR=../pset_2/src/res/data/raw
```

Compose resuelve esa ruta desde el directorio de `pset_4/docker-compose.yml`. Dentro de Kestra se ve como `/usr/data/landing`, read-only. Las tareas no necesitan conocer el path del host. No se copian los ZIP de varios GB ni se crean enlaces simbólicos. Un path inexistente falla porque `create_host_path` está desactivado.

Archivos requeridos:

- `smartlog2018ssd.zip`
- `smartlog2019ssd.zip`
- `ssd_failure_label.csv.zip`

`smart_log_20191231.csv.zip` no pertenece a los tres datasets soportados por el flow heredado. No se incorpora silenciosamente a esta ingesta.

Verificar la configuración sin imprimir credenciales:

```sh
docker compose -p pset_4 --env-file src/res/env/.env config --quiet
python3 src/main/python/data_demo/manage.py check
```

El segundo comando comprueba el montaje efectivo, sus permisos de lectura y los archivos/scripts. No exige que el daemon esté levantado y no prueba acceso a Snowflake.

Las variables Snowflake del `.env` siguen siendo las del proyecto PSet 2. El destino de Bronze está definido en el flow como `S_CDATOS_PSET2.S_CDATOS_PSET2_BRONZE`. dbt lee esa Bronze y construye `S_CDATOS_PSET2_SILVER` y `S_CDATOS_PSET2_GOLD`. Spark publica en `S_CDATOS_PSET2.S_CDATOS_PSET2_OBT`. No confundir esa base con `S_CDATOS_PSET4.S_CDATOS_OPERACIONES`, usada para inferencia/monitoreo.

Kestra lee `SECRET_SNOWFLAKE_PAT`, una copia base64 de `SNOWFLAKE_EDA_PAT`, para autenticar sus tareas JDBC. Las otras credenciales `SECRET_SNOWFLAKE_*` identifican cuenta, usuario, rol y warehouse. `SECRET_SNOWFLAKE_PASSWORD` se conserva solo por compatibilidad, pero Bronze ya no lo utiliza. dbt y Snowpark prefieren el PAT sin base64 en su campo de conexión `password`, igual que el helper Spark. El password humano queda como fallback para entornos sin PAT. Deben representar la misma cuenta/rol/datos. El warehouse de Spark puede ser el dedicado de mayor capacidad. La base y los permisos deben existir. Los scripts opcionales `src/res/config/snowflake/bootstrap/001...004` se ejecutan en orden y en una misma worksheet si falta el bootstrap. Con los datos ya cargados no es necesario recrear la base.

## 2. Arrancar Docker Desktop y reutilizar la imagen Snowpark

En macOS, si el daemon no está activo:

```sh
open -a Docker
```

Esperar a que Docker Desktop indique que el motor está listo y comprobar:

```sh
docker info >/dev/null
docker image inspect pset_2-snowpark-connect:latest >/dev/null
```

La segunda comprobación confirma que se reutiliza la imagen existente. Solo si no existe, construirla con el Dockerfile preservado, sin modificar PSet 2:

```sh
docker build \
  -f src/res/docker/custom-images/Dockerfile.pset2.snowpark \
  -t pset_2-snowpark-connect:latest \
  src/res/docker/custom-images
```

No se vuelve a construir esa imagen durante los arranques normales.

## 3. Levantar los servicios de la cadena

```sh
docker compose -p pset_4 --env-file src/res/env/.env up -d --build \
  kestra-postgres kestra dbt-ui-backend dbt-ui snowpark-connect

docker compose -p pset_4 --env-file src/res/env/.env ps
```

Esto aplica el nuevo montaje raw y monta los helpers de demo en Kestra, dbt y Snowpark Connect. El contenedor OBT queda activo esperando comandos. El build de dbt solo es necesario si la imagen no existe o cambió su Dockerfile. No hace falta levantar el API ni descargar el modelo H200 para esta parte del video.

Comprobar desde los contenedores:

```sh
docker compose -p pset_4 --env-file src/res/env/.env exec kestra \
  ls -lh /usr/data/landing

docker compose -p pset_4 --env-file src/res/env/.env exec dbt-ui-backend \
  python /workspace/data_demo/run.py check-dbt

docker compose -p pset_4 --env-file src/res/env/.env exec snowpark-connect \
  python /workspace/data_demo/run.py check-obt
```

Estas comprobaciones verifican archivos, binarios e imports. El acceso real a Snowflake se comprueba al ejecutar el pipeline. Los errores de red/política de cuenta o de permisos no se pueden resolver con idempotencia.

## 4. Ejecutar TODO desde un solo runner

Ejecución completa por defecto:

```sh
python3 src/main/python/data_demo/manage.py run
```

Este comando usa únicamente la librería estándar de Python en el host. Obtiene URL/credenciales de la configuración Compose en memoria, valida los tres YAML con el servidor Kestra, importa/actualiza los flows de diagnóstico, Bronze y runner y lanza `datos_end_to_end`. No imprime contraseñas. Devuelve `EXECUTION_ID`.

Por defecto:

- Reingiere todos los CSV fechados de ambos ZIP SMART y el ZIP de etiquetas.
- Ejecuta `dbt deps` y `dbt build` para todo el DAG y sus tests, sin selector ni `--full-refresh`.
- Ejecuta el job OBT sin restricciones de fecha/SSD y publica las tablas canónicas RN/R/N tras validarlas.

Este último comportamiento responde a la decisión del equipo de permitir reconstruir las tablas posteriores a Bronze. El modelo entrenado en H200 no se reentrena ni se vuelve a registrar. Los datos actuales sí cambian si las fuentes o la lógica del pipeline cambiaron.

La carga histórica y los rebuilds completos no están diseñados para terminar dentro de los siete minutos del video. Grabar el lanzamiento y el resultado con el mismo execution ID, recortando esperas de forma explícita.

### Alternativa para el video con Bronze ya poblada

Repetir solo un día de cada año en Bronze, pero ejecutar el dbt completo y reconstruir la OBT completa a partir de todo Gold:

```sh
python3 src/main/python/data_demo/manage.py run --sample-ingestion
```

Las fechas por defecto de ese replay corto son `2018-01-03` y `2019-11-01`, comprobadas en los ZIP existentes. Las demás filas de Bronze permanecen. Esto demuestra una ingesta real e idempotente, no simula los pasos ni limita el DAG de dbt o la población OBT.

Se pueden cambiar las fechas:

```sh
python3 src/main/python/data_demo/manage.py run --sample-ingestion \
  --smart-2018-start 2018-01-03 --smart-2018-end 2018-01-04 \
  --smart-2019-start 2019-11-01 --smart-2019-end 2019-11-02
```

Solo para ensayar sin publicar OBT, añadir `--bounded-obt`. Conserva stages validadas de 100 SSD y noviembre 1–4. No sustituye a la publicación completa solicitada y no cambia la ejecución completa de dbt.

## 5. Seguir una única ejecución en Kestra

Abrir la UI en `http://127.0.0.1:8090`, salvo que `.env` cambie `KESTRA_PORT`. Ir a namespace `ssd_failure_prediction.pset4`, flow `datos_end_to_end`. Los tres enlaces Subflow muestran sus respectivas ingestas Bronze.

Para consultar por terminal:

```sh
EXECUTION_ID='pegar-el-id-devuelto'
python3 src/main/python/data_demo/manage.py status "$EXECUTION_ID"
```

Mostrar en el video:

1. El bind read-only y los ZIP existentes de PSet 2.
2. La ejecución padre y sus tres subflows Bronze, incluido MERGE y reconciliación.
3. `build_and_test_complete_dbt_project`: modelos Silver/Gold y tests reales.
4. `build_and_validate_spark_obt`: stages, validaciones, publicación canónica y run ID.
5. El estado final y las tablas Snowflake.

La UI dbt está disponible en `http://127.0.0.1:5174` por defecto para inspeccionar el mismo proyecto. El runner utiliza el CLI dentro del backend, por lo que la UI dbt puede no tener una entrada de ejecución en su historial propio. La ejecución autoritativa de esta demo es la de Kestra y los artefactos dbt.

## 6. Comprobar resultados

En una worksheet Snowflake:

```sql
SELECT RUN_ID, RUN_STATUS, STARTED_AT_UTC, COMPLETED_AT_UTC
FROM S_CDATOS_PSET2.S_CDATOS_PSET2_OBT.OBT_MC1_RUN_AUDIT
ORDER BY STARTED_AT_UTC DESC
LIMIT 5;

SELECT COUNT(*) AS ROW_COUNT
FROM S_CDATOS_PSET2.S_CDATOS_PSET2_OBT.OBT_MC1_RN;
```

Una publicación completa exitosa debe mostrar `SUCCEEDED` y las tablas RN/R/N publicadas. Los logs del job distinguen `PRODUCTION` de `NON_PRODUCTION`. Las publicaciones de las tres tablas son sentencias separadas, no una transacción atómica conjunta. Si falla una publicación, revisar la auditoría y las tablas antes de repetir.

Los artefactos `target/manifest.json` y `target/run_results.json` quedan en `src/main/dbt/ssd_failure_prediction/` dentro de su directorio target. Los logs dbt y Spark permanecen en `src/res/logs/dbt` y `src/res/logs/spark`. Kestra conserva salida de comandos, task IDs y ejecución. No subir ZIP, credenciales ni artefactos de runtime al repositorio.

## Idempotencia y alcance

Bronze usa `(SOURCE_ARCHIVE, SOURCE_FILE, SOURCE_ROW)` como clave y `SOURCE_SHA256` para actualizar solo contenido distinto. Reejecutar una fuente idéntica no duplica esas filas. No hay DELETE de filas omitidas por una fuente posterior.

Los modelos Silver base usan MERGE incremental, mientras que varias transformaciones Silver y Gold son tablas reconstruidas. Spark sobrescribe stages únicas de cada run y publica con `CREATE OR REPLACE ... CLONE ... COPY GRANTS`, añadiendo una fila de auditoría por intento. Por ello la cadena es repetible, pero el historial de ejecuciones crece y los objetos posteriores a Bronze se reconstruyen. No afirmar que cada capa usa el mismo ID de idempotencia.

Ejecutar un solo productor de datos a la vez: no lanzar simultáneamente el pipeline de PSet 2 sobre las mismas tablas. La concurrencia del flow padre protege ejecuciones de ese flow, no todos los posibles escritores externos.

## Validación realizada en esta modificación

- El path Compose resuelve al raw de PSet 2 y está marcado read-only, sin creación automática de directorio.
- El planner real encontró 361 CSV SMART de 2018, 355 de 2019 y un CSV de etiquetas.
- Los dos días de replay corto se planificaron correctamente.
- La preparación real de etiquetas produjo 16 305 filas sin escribir Snowflake.
- El inventario de scripts dbt/Spark y sus hashes se conserva en `docs/requisitos/importaciones_demo.json`. Se añadieron las pruebas Spark que faltaban.
- Pasaron ocho pruebas del nuevo runner, verificando orden, propagación de fallos, modos full/bounded y montaje. La suite completa pasó 102 tests en la imagen CI Python 3.12 sin red. Los dos tests Spark se ejecutaron aparte en su runtime específico.
- Después de levantar la infraestructura, `snowpark-connect` quedó running/healthy.
- El servidor Kestra validó e importó los flows en namespace PSet4, sin lanzar la ejecución de datos.
- `dbt parse --no-partial-parse` pasó dentro del backend real con dbt 1.12.5 y adaptador Snowflake 1.12.1. El manifest contiene 17 modelos, 139 tests y tres sources.
- Los dos tests heredados de contratos Spark pasaron dentro de `snowpark-connect`. Los warnings de exporters OpenTelemetry ausentes y librería Hadoop nativa no impidieron esos tests.
- El preflight ejecutado dentro de Kestra planificó 361 + 355 + 1 CSV desde el bind real y confirmó el modo de publicación completa.
- No se ejecutaron la reingesta, `dbt build` ni la publicación OBT contra Snowflake durante estas comprobaciones. Parse y contratos locales no prueban permisos/conectividad de la cuenta ni éxito a escala del rebuild.

La demo de datos cubre el punto ingesta→OBT de la página 8. El video completo todavía debe incluir API, rollback, alertas, entrenamiento/aprobación y fallback.

## Compatibilidad de la UI dbt actual

El backend instalado usa `WICKD_DBT_PROJECTS_PATH`, `WICKD_DATA_DIR` y `WICKD_DBT_VENV_DIR`. Los nombres antiguos `DBT_UI_*` no configuran esa versión. Compose apunta el workspace a `/workspace/dbt-projects`, el estado a `/var/lib/dbt-ui` y dbt al venv ya incluido en la imagen. El frontend resuelve el backend mediante DNS de Docker con refresco periódico, y su healthcheck consulta `/api/health`, para detectar fallos de proxy aunque el HTML estático siga respondiendo.
