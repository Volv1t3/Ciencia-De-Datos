# Registro de cambios

| Origen | Cambio | Archivos | Validación / pendiente |
|---|---|---|---|
| Solicitud del equipo 2026-12-02 | Estructura src/main por tecnología y src/res como PSet 2 | README, árbol local | Matriz cubre las 12 páginas |
| Integración PSet 2 | Copiar ingesta, dbt, Spark jobs/lib y configuraciones; excluir secretos/logs/datasets | src/main, src/res | Inventario y hashes en requisitos/importaciones.json |
| Integración PSet 3 | Conservar paquete src, notebooks, tests, locks y evidencia dentro de training | src/main/python/training | Copia inicial sin cambiar lógica |
| Compatibilidad | MLflow servidor/cliente Spark 3.1.1; almacenamiento local separado de PSet 2 | Compose, config/spark/requirements.txt | Build/runtime pendientes |
| Observabilidad | Base FastAPI, Prometheus y Grafana, puertos separados de PSet 2/3 | API, Compose, provisioning | No equivale a inferencia o monitoreo por lote |
| Documento vs solicitud | Equivalencia proyecto_final y carpeta pset_4; recursos bajo src/res | docs/01_requisitos.md | Mantener equivalencia al empaquetar entrega |

Pendiente recibir/localizar observaciones docentes PSet 1–3 y memo/pitch PSet 1.
No se inventan correcciones ni se cambian target, horizonte, métricas o umbral.
El logger histórico incorpora `fase=reentrenamiento` y reutiliza la firma registrada del champion.
Los scripts H200 heredados son referencias históricas; sus rutas/servicios aún deben adaptarse.

2026-12-02: registro decisional live. Se aprovisionaron PREDICCIONES/CLASIFICACIONES y la vista AUDITORIA_CLASIFICACIONES; se preservó deduplicación por hash y se añadió historial por UUID. Worker transaccional, tests de rollback, linaje del snapshot y rebuild del API verificados mediante una petición HTTP real y lectura Snowflake. Evidencia: docs/evidencia/registro_clasificaciones.md.

2026-12-02: separación solicitada: API sin Snowflake/credenciales/uploader, transacciones host en src/res/operational/transactions, runtime de ingesta exclusivo de Kestra con DDL previo y deduplicación, archivo de confirmados y logs MDC persistidos para ambos servicios. Se corrigió también el ciclo periódico de recarga del modelo al eliminar inicialización duplicada del uploader antiguo. Ver docs/evidencia/separacion_api_kestra.md.

2026-12-02: CI en raíz Git .github/workflows/pset4-ci.yml (push/PR/manual), grupo pset4-ci, Python 3.12, builds API/ingesta sin cache, suite completa host y Docker sin red, fixtures locales y reportes JUnit. La capa de tests enlaza el baseline incluido en la imagen productiva. Validación: docs/evidencia/pset4_ci.md.


| Hallazgo incorporado en §§7–9 | Cambio y ubicación |
|---|---|
| Diferencia entre el umbral servido y el umbral calibrado por ventana | `registry/transitions.py`: guarda igualdad de τ para challenger, procedencia y presupuesto para ambos. Reporta costo servido del champion |
| Poco soporte de desempeño en el replay | `retraining/politica.py`: 20 eventos, racha de 2 y calendario de 8. Se registra la decisión real por lote |
| Respaldo histórico constante frente a la regla de negocio | `retraining/respaldo.py`: exporta CDF R_198 y calibra con el presupuesto de CV. API declara la variante activa |
| PSet 1 · precaución antes de intervenir | `docs/evidencia/etica_y_negocio.md`: revisión de tickets, omisiones y diferencias por edad. Notebook 08 actualiza el escenario de costos |

2026-12-10: API de inferencia desplegada en el H200 junto al registro MLflow: `docker-compose.api-h200.yml` (red del host, uvicorn solo en loopback, uid/gid de la cuenta SSH) y `src/res/docker/desplegar_api_h200.sh` (copia HEAD, construye `pset4-api-h200:<sha>`, verifica `/salud` y `/modelo`). Champion v5 servido sin respaldo; los 5 casos de regresión coinciden por túnel. Ver docs/evidencia/api_h200.md.
