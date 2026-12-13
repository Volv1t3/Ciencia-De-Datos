# PSet 4 — Despliegue y operación de predicción de fallas SSD

Implementación integrada de inferencia, auditoría durable, simulación y monitoreo, con el layout de PSet 2.
FastAPI carga `models:/ssd-failure-modelo@champion` desde el registro H200, con recarga por alias sin reconstruir la imagen.
En Docker Desktop, el túnel del host `127.0.0.1:5050` se alcanza por `http://host.docker.internal:5050`.
El Compose también levanta un MLflow local vacío (puerto 5051); el registro de producción vive en el H200.

CI usa fixtures versionados y un registro MLflow SQLite temporal. Las pruebas se ejecutan sin servicios externos.
La simulación ejecutada contiene ocho lotes de noviembre y dos escenarios pareados. El monitoreo tiene 21 paneles,
alertas idempotentes y calibración validada solo para edad. El ciclo de reentrenamiento, la retirada y el análisis de negocio tienen pruebas offline. La ejecución en vivo y los entregables finales siguen en el inventario de pendientes.
Consultar primero [los pendientes del PDF](docs/05_pendientes.md), [la matriz completa](docs/01_requisitos.md)
y [la calibración PSI](docs/evidencia/calibracion_psi.md).

## Estructura

```text
pset_4/
├── docker-compose.yml                 # Kestra, dbt, Spark, MLflow, API, Prometheus, Grafana
├── requirements.txt                  # entorno API/desarrollo, separado de RAPIDS
├── src/
│   ├── main/
│   │   ├── python/
│   │   │   ├── api/                   # FastAPI: contrato, inferencia, fallback, auditoría y métricas
│   │   │   ├── training/              # PSet 3: src/, notebooks/, scripts/, tests/, docs/
│   │   │   ├── spark/                 # jobs y lib heredados de PSet 2
│   │   │   ├── simulacion/            # lotes y maduración de targets
│   │   │   ├── monitoreo/             # métricas, deriva, alertas, exportador
│   │   │   ├── retraining/            # entrenamiento, evaluación y promoción
│   │   │   └── registry/              # exportación y contrato del modelo
│   │   ├── dbt/ssd_failure_prediction/
│   │   ├── kestra/flows/
│   │   ├── grafana/dashboards/
│   │   ├── prometheus/                # futuras reglas de sistema
│   │   ├── mlflow/                    # estado local privado, como en PSet 2
│   │   ├── notebooks/                 # simulación 06, monitoreo 07 y negocio 08
│   │   └── github/workflows/          # guía del workflow activo en raíz Git
│   └── res/
│       ├── config/                    # api, dbt, kestra, spark, snowflake, grafana, prometheus
│       ├── docker/custom-images/
│       ├── env/.env.example
│       ├── data/                      # raw, reference, batches, predictions
│       ├── logs/                      # api, dbt, kestra, spark
│       └── prompts/
├── tests/fixtures/                    # champion exportado, muestra etiquetada y firma
└── docs/                              # requisitos, decisiones, historial y evidencia
```

`src/main/<tecnología>` contiene código y definiciones; `src/res` conserva las categorías de PSet 2.
Se respeta el nombre local `pset_4` pedido por el equipo; la equivalencia con `proyecto_final/` del PDF está documentada.
No se crea otro repositorio Git ni se modifica PSet 2/3.

## Base de infraestructura

Desde este directorio, con Docker y Compose v2:

```bash
cp src/res/env/.env.example src/res/env/.env
# Completar los placeholders antes de arrancar; el archivo privado no se versiona.
docker compose --env-file src/res/env/.env config --quiet
docker compose --env-file src/res/env/.env up -d --build
```

Ese único comando levanta Kestra, Spark, dbt, MLflow, la API, Prometheus y Grafana. El MLflow del Compose arranca vacío: el MLflow de producción (champion v5 y los runs del PSet 3) vive en el H200 y la API lo usa por `MLFLOW_TRACKING_URI` (túnel `127.0.0.1:5050`). No se migra porque cambiaría versiones y `run_id`.

Este comando levanta la base integrada, NO completa el PSet 4. Los servicios heredados requieren sus credenciales.
No ejecuta ingestas, entrenamiento, importación de flujos, bootstrap Snowflake ni predicciones automáticamente.

| Servicio | Puerto local por defecto | Estado/configuración |
|---|---:|---|
| FastAPI | 8000 | `/salud`, `/modelo`, `/modelo/contrato`, `/predecir`, `/metrics`, `/docs` |
| Grafana | 3000 | dashboards HTTP y por lote, 21 paneles y anotaciones de eventos |
| Prometheus | 9090 | scrape de API y exporter de monitoreo, retención 90 días |
| Kestra | 8090 / 8091 | UI / management; Postgres persistente |
| dbt UI | 5174 | proyecto heredado de PSet 2 |
| Spark/Jupyter | 4050 / 4051 | jobs y librerías PSet 2; notebooks EDA no duplicados |
| MLflow local | 5051 | servidor **3.1.1**, vacío; estado separado del registro H200 de producción |
| Retraining worker | — | Coordinación de Kestra con H200 por SSH o entrenamiento CPU local |
| Postgres Kestra | 5434 | estado del orquestador |

Todos los puertos se publican en loopback. La plantilla conserva Snowflake, dbt, Spark y secretos Kestra de PSet 2,
con placeholders. Los modelos exportados de prueba y fallback sí están versionados. Los `.env`, bases operacionales, ZIP y logs reales permanecen privados.
Las variables Snowflake y los nombres de esquema de los SQL heredados deben concordar: cambiar `.env` no retargetea todo el SQL.
`OBT_TABLA` conserva RN de PSet 3; su loader selecciona la representación R para el champion.
Los paths de los volúmenes mantienen el estilo PSet 2. No ejecutar `down -v` si se necesita conservar el estado.

## Orden end-to-end

1. **Fuente → Raw:** obtener los ZIP originales en `src/res/data/raw/`; consultar `docs/historial/pset_2/02_ingesta_kestra.md`.
2. **Bronze:** aplicar el bootstrap Snowflake (`src/res/config/snowflake/bootstrap/001`–`004`, en orden) y registrar/ejecutar `src/main/kestra/flows/bronze_ingestion.yml`. Sus retries/backfill se conservan.
3. **Silver → Gold:** ejecutar dbt desde su UI; configuración en `src/res/config/dbt/profiles` y pruebas de datos heredadas.
4. **OBT:** ejecutar el job `build_mc1_obt.py` del servicio `snowpark-connect`; ver historial PSet 2. No reconstruir la OBT existente sin necesidad.
5. **EDA → modelo:** trabajar desde `src/main/python/training/notebooks`, en el runtime H200 de PSet 3. Se preservan los notebooks 01–06 y salidas.
6. **Registro:** conectar al registro H200 y verificar contrato, baseline y dependencias según `docs/02_contrato_modelo.md`.
7. **API:** verificar carga por alias, `/modelo`, firma y predicciones. La API publica JSONL durable y Kestra ingiere Snowflake. Contrato, fallback y CI offline están implementados.
8. **Simulación:** ejecutar `produccion_lotes.yml`, ocho lotes no vacíos y reloj simulado de 30 días. Notebook de deriva ejecutado y guía en [simulación de producción](docs/evidencia/simulacion_produccion.md).
9. **Monitoreo:** ejecutar `monitoreo.yml` después de cada lote y refrescar al madurar. Snowflake conserva MONITOREO y Grafana muestra métricas y eventos. La calibración PSI global y la referencia conceptual comparable siguen pendientes.
10. **Reentrenamiento:** preparar el H200 propio con el snapshot PSet 3, lanzar el flujo por desempeño o calendario y decidir en la pausa. Las instrucciones incluyen un ejecutor CPU local, comprobación CUDA→CPU y exportaciones. [Runbook de reentrenamiento](docs/evidencia/reentrenamiento.md).
11. **Entrega:** CI/CD, exportaciones, correcciones, memo, presentación y video; checklist en `docs/04_entrega.md`.

Registro, API, simulación ampliada y base de monitoreo tienen implementación y evidencia en sus documentos específicos. Ver `docs/evidencia/promocion_y_rollback.md` para el gate económico y rollback live, y `docs/evidencia/ventanas_cv_comparables.md` para el replay de 2048 SSD. La calibración de alertas y la demostración del ciclo H200 conservan trabajo pendiente. Los pasos heredados no se reejecutaron durante esta organización.
Los notebooks históricos usan `../docs` y `from src import ...`; mantener su directorio de ejecución.
Los scripts de colas H200 conservan rutas de `pset_3` y no son lanzadores de PSet 4: requieren adaptación antes de usarlos aquí.
Los Dockerfiles GPU se conservan como referencia; no se arranca un entrenador H200 en la máquina local.

## Publicación de la API

GitHub Actions publica en GHCR la imagen de la API del SHA exacto que pasó `PSET 4 CI`, para pushes a la rama por defecto. El workflow reconoce `master` y `main`. La plantilla `.env.example` ya fija la última imagen con CD en verde, `API_IMAGE=ghcr.io/volv1t3/ciencia-de-datos:09208f00694faa12b4f825163a700c631ea829d1` (merge del 13-12-2026). Para una versión posterior, tomar el SHA de la última corrida verde de `PSET 4 CD` y ejecutar:

```bash
docker compose --env-file src/res/env/.env pull api
docker compose --env-file src/res/env/.env up -d --no-build api
```

La compilación local se conserva con `API_IMAGE=pset4-api:local` y `up -d --build api`. El código se publica después de CI porque reproduce el contrato con artefactos fijos. La versión del modelo cambia mediante Registry tras una comparación económica en datos maduros y el dictamen de una persona. [Resultado de negocio y supervisión](docs/evidencia/etica_y_negocio.md).

## API en el H200

La API también corre en el H200, junto al registro MLflow: red del host, uvicorn en `127.0.0.1:8000` y acceso desde la laptop por túnel SSH. En el H200, desde este directorio:

```bash
API_UID=$(id -u) API_GID=$(id -g) docker compose -f docker-compose.api.yml up -d --build
```

Desde la laptop: `ssh -NT -L 8000:127.0.0.1:8000 <usuario>@172.28.230.10` y luego `http://localhost:8000/docs`. Arquitectura, operación, verificación y límites: [API de inferencia en el H200](docs/evidencia/api_h200.md).

## Validación y desarrollo

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
PYTHONPATH=src/main/python .venv/bin/python -m uvicorn api.main:app --port 8000
# Pruebas offline con fixtures versionados:
PYTHONPATH=src/main/python .venv/bin/python -m pytest tests/
```

`tests/` cubre contrato, regresión del champion, PR-AUC del fixture, negocio, fallback, ingesta, simulación, promoción, alertas y durabilidad. La métrica del fixture enriquecido no representa desempeño poblacional.
Pruebas históricas: `cd src/main/python/training && python -m pytest tests/`, dentro del runtime compatible.
Las dependencias de API, ingesta y pruebas están separadas en sus requirements. El CI construye y prueba imágenes sin conectividad de servicios.

Documentación: [requisitos](docs/01_requisitos.md), [contrato](docs/02_contrato_modelo.md),
[operación](docs/03_operacion.md), [entrega](docs/04_entrega.md), [cambios](docs/cambios.md).

## Reutilización de Snowpark Connect

PSet 4 usa `SNOWPARK_CONNECT_IMAGE=pset_2-snowpark-connect:latest`, sin `build` y con `pull_policy: never`.
La imagen local verificada contiene PySpark 3.5.6 y Snowpark Connect 1.44.0; el Dockerfile coincide con PSet 2.
Debe existir en el host antes de arrancar. En otro host, construirla desde PSet 2 o cargar una exportación y ajustar esa variable.
Las variables antiguas SNOWPARK_SPARK_VERSION/HADOOP_PROFILE/CONNECT_VERSION ya no controlan este servicio.
El servicio `spark` conserva su build propio y sus requisitos actualizados.

## Registro de clasificaciones

La auditoría de inferencia usa PREDICCIONES (inputs deduplicados) y CLASIFICACIONES (cada UUID de decisión) en `S_CDATOS_PSET4.S_CDATOS_OPERACIONES`. La vista `AUDITORIA_CLASIFICACIONES` muestra inputs y outputs de cada evento. Ver [verificación live y consultas](docs/evidencia/registro_clasificaciones.md).

## Separación de inferencia e ingesta

El API solo publica transacciones en `src/res/operational/transactions/pending/` y logs JSON/MDC en `src/res/logs/api/`. No contiene conector ni credenciales Snowflake.

Kestra ejecuta `predicciones_replay.yml` cada 5 minutos: primero provisiona el esquema, luego ingiere/deduplica mediante el servicio separado `transactions-ingestion`. Archiva confirmados en `transactions/processed/` y persiste logs de ejecución/MDC en `src/res/logs/kestra/`. Ver [diseño y validación](docs/evidencia/separacion_api_kestra.md). Esta sección reemplaza la arquitectura anterior de uploader dentro del API.

## Integración continua PSet 4

El workflow de la raíz Git `.github/workflows/pset4-ci.yml` se llama **PSET 4 CI** y corre en cada push/PR. Instala dependencias, ejecuta `pytest tests/`, construye API e ingesta desde cero, y vuelve a ejecutar todos los tests en el contenedor derivado del API sin networking. Usa fixtures locales: no necesita VPN, servidores MLflow/Snowflake, `.env` ni secrets. Publica reportes JUnit. Ver [validación del CI](docs/evidencia/pset4_ci.md).

## Demo de ingesta → dbt → Spark

El flow único `ssd_failure_prediction.pset4.datos_end_to_end` reutiliza los ZIP de `../pset_2/src/res/data/raw` mediante un bind read-only, ejecuta los tres datasets Bronze, el DAG completo de dbt y la publicación OBT en `snowpark-connect`. Ejecutar `python3 src/main/python/data_demo/manage.py run` después de levantar los servicios. El modo por defecto reingiere todo y publica las tablas canónicas. Para el video con Bronze ya cargada, `--sample-ingestion` limita solo el replay Bronze. Guía completa y comandos de preparación: [06_demo_datos.md](docs/06_demo_datos.md).
