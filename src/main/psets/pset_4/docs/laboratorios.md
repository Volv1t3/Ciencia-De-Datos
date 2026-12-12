# Ejercicio 3 de los laboratorios, Semanas 13 a 15

Los laboratorios piden aplicar cada sesión al proyecto en `psets/proyecto/`. En este repositorio el proyecto es `pset_4` (ver la equivalencia con `proyecto_final/` en el [README](../README.md)), así que cada entregable apunta a su archivo aquí. Las rutas son relativas a `pset_4/`.

## Semana 13, Sesión 1: registro de modelos

| Entregable | Dónde está |
|---|---|
| Modelo en el registro con alias de producción | `ssd-failure-modelo@champion` (v5) en el MLflow del H200; carga en `src/main/python/api/services/loader.py` |
| El servicio carga por alias y responde la versión | `/predecir`, `/modelo` y `/salud` devuelven `version_modelo` y `run_id`; prueba `test_contract_and_alias_reload` en `tests/test_api.py` |
| Promoción y vuelta atrás | `src/main/python/registry/transitions.py`, `demonstrate_rollback.py`; [promoción y rollback](evidencia/promocion_y_rollback.md) |
| Sección **Versionado y registro** | [versionado_registro.md](versionado_registro.md) |

## Semana 13, Sesión 2: monitoreo en producción

| Entregable | Dónde está |
|---|---|
| Middleware de latencia y código, ruta de métricas | `src/main/python/api/metrics/http.py` en `/metrics` (Prometheus): solicitudes por código y latencia; los percentiles p50/p95 los calcula Grafana |
| Registro de cada predicción | JSONL durable de `src/main/python/api/audit/`, ingerido por Kestra a `PREDICCIONES` y `CLASIFICACIONES` |
| Pruebas con `tmp_path` | `tests/test_audit.py` (predicción registrada) y `test_metrics_separate_validation_from_server_errors` en `tests/test_api.py` (422 contra 5xx) |
| Desempeño por período y versión | `src/main/python/simulacion/metrics.py` y `monitoreo/`, tabla `SIMULACION_EVALUACIONES`; notebook `07_analisis_monitoreo.ipynb` |
| Tabla de métricas | [monitoreo.md](monitoreo.md) |

## Semana 14, Sesión 1: deriva

| Entregable | Dónde está |
|---|---|
| Simulación con PSI en ventanas normales y dos derivas | `src/main/python/simulacion/drift.py`, notebook `06_simulacion_produccion.ipynb`, calibración en `monitoreo/calibration.py` |
| Alerta de deriva en el servicio, con su prueba | `monitoreo/deriva.py` y `psi_policy.py`, flujo `monitoreo.yml`; `tests/test_monitoring.py` y `tests/test_psi_policy.py` |
| Sección **Deriva** | [monitoreo.md](monitoreo.md#deriva) |

El monitor de deriva corre por lote en Kestra, no dentro de la API: el patrón del proyecto es batch diario, y la API solo publica las predicciones.

## Semana 14, Sesión 2: comunicación

| Entregable | Dónde está |
|---|---|
| Diapositiva técnica | [resultados_tecnico.pdf](resultados_tecnico.pdf) |
| Diapositiva ejecutiva | [resultados_ejecutivo.pdf](resultados_ejecutivo.pdf) |

Las dos se generan con `python docs/resultados/construir_diapositivas.py`.

## Semana 15, Sesión 1: criterio de retirada

| Entregable | Dónde está |
|---|---|
| `docs/criterio_retirada.md` | [criterio_retirada.md](criterio_retirada.md); configuración en `src/res/config/retraining/etica.yml` |
