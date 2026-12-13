# CI offline de PSet 4

Workflow real: `.github/workflows/ci.yml` en la raíz Git (renombrado desde `pset4-ci.yml` el 13-12-2026; `cd.yml` se dispara por el nombre del workflow, que no cambió). Nombre PSET 4 CI, job pset4-ci, grupo de concurrencia pset4-ci-<PR/ref>. Eventos: cada push, cada pull_request y ejecución manual. No se filtra por rutas ni por rama.

## Secuencia

1. Checkout del código y fixtures del commit; Python 3.12 en ubuntu-24.04.
2. Instalar requirements.txt, incluyendo dependencias API, ingesta y pytest.
3. Ejecutar TODOS los tests de pset_4/tests y producir JUnit.
4. Construir imágenes de producción API y Kestra ingestion con --pull --no-cache. Sin cachés de build configurados en Actions.
5. Smoke offline de ambas imágenes: API sin paquete Snowflake/ingesta; ingesta sin API.
6. Construir una capa de tests sobre la misma imagen API recién construida. Añade herramientas de test, consumidor, tests/fixtures y código de métrica de entrenamiento. La ruta de fallback usada por los tests enlaza al artefacto de producción /app/fallback.
7. Ejecutar nuevamente todos los tests con docker run --network none y usuario del runner, generando JUnit del contenedor.
8. Subir reports/*.xml como artifact pset4-pytest-<run>-<attempt>, incluso ante fallos, retención 14 días.

Las acciones oficiales checkout/setup-python/upload-artifact v6 están fijadas por SHA verificado. Permisos contents:read, sin persistir credenciales del checkout. Este workflow no despliega servicios ni publica imágenes; CD es un requisito separado.

## Contratos cubiertos

- 200 y respuesta de inferencia; 422 por campo faltante, tipo incorrecto, columna extra y bandera fuera del vocabulario numérico {0,1}. El champion tiene 419 features numéricas, sin categorías de texto.
- Modelo real exportado con save_model: regresión de scores y PR-AUC por evento del fixture etiquetado, hash verificado, tolerancias declaradas en labeled_reference.json.
- Dos políticas de negocio: score >= tau produce alerta preventiva con revisión/migración; score < tau mantiene operación normal. No se presupone monotonicidad de XGBoost que no haya sido entrenada como restricción.
- Baseline real PSet 3 ante fallo de carga e interruptor FORCE_FALLBACK.
- Auditoría durable, consumidor idempotente, rollback, aislamiento API/ingesta, MDC y errores de fsync.

## Independencia de servicios

Se mantiene el paquete Python mlflow para leer los modelos locales. No se arranca ni se contacta servidor MLflow, Snowflake o Kestra; no hay VPN, SSH, .env ni secrets de CI. Las URLs MLflow apuntan deliberadamente a 127.0.0.1:1 y en el contenedor se deshabilita la red. El conector Snowflake se instala para las pruebas unitarias del escritor, que utilizan un conector simulado.

Deben incluirse en el commit tests/fixtures/champion, champion_signature.json, prediction_regression.json, labeled_histories.parquet, labeled_reference.json y src/res/models/fallback, junto con el código. CI nunca regenera esos fixtures ni consulta las tablas para recalcular la referencia.

## Validación local

- actionlint 1.7.12: aprobado.
- Suite local: 25 tests aprobados, con MLflow dirigido a puerto cerrado.
- Builds reales API/ingesta con --pull --no-cache: aprobados.
- Ambos smoke checks sin red: aprobados.
- Dockerfile.pset4.ci construye una imagen autocontenida con fixtures: 25 tests aprobados en Linux/Python 3.12.16 con --network none; JUnit confirma 0 fallos, 0 errores y 0 omitidos en reports/pytest-container.xml.

El runner GitHub es ubuntu-24.04 AMD64; la validación local Docker usa Linux ARM64 sobre Docker Desktop. El workflow todavía no se ejecutó en GitHub: debe incluirse en un commit/push junto con los fixtures. No se modificó ningún servicio en ejecución durante estas pruebas.

## Reproducción local

Desde pset_4, después de instalar requirements.txt:

```bash
PYTHONPATH=src/main/python python -m pytest tests/ -ra

docker build --pull --no-cache -f src/res/docker/custom-images/Dockerfile.pset4.api -t pset4-api:ci .
docker build --pull --no-cache -f src/res/docker/custom-images/Dockerfile.pset4.ingestion -t pset4-ingestion:ci .
docker build --no-cache -f src/res/docker/custom-images/Dockerfile.pset4.ci -t pset4-tests:ci .
mkdir -p reports
docker run --rm --network none --user "$(id -u):$(id -g)" \
  -v "$PWD/reports:/reports" \
  -e MLFLOW_TRACKING_URI=http://127.0.0.1:1 \
  -e MLFLOW_REGISTRY_URI=http://127.0.0.1:1 \
  -e MLFLOW_HTTP_REQUEST_TIMEOUT=2 -e MLFLOW_HTTP_REQUEST_MAX_RETRIES=0 \
  pset4-tests:ci python -m pytest tests/ -ra --junitxml=/reports/pytest-container.xml
```

Referencias de acciones: [checkout](https://github.com/actions/checkout), [setup-python](https://github.com/actions/setup-python), [upload-artifact](https://github.com/actions/upload-artifact).
