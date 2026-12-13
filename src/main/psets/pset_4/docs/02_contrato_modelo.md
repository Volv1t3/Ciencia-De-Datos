# Continuidad del entrenamiento y registro

## Evidencia local verificada

`src/main/python/training/docs/registro.json` registra:

- Modelo `ssd-failure-modelo`; champion versión **5**, run `ee39486d8f394a31898a059488f704eb`.
- Challenger versión **6**, run `b69b085d65324ddb8a6b11aa65e7c5e8`.
- PR-AUC por evento de prueba champion: **0.01937829472098547**.
- Snapshot SHA-256 `c0b1ea5c055579e01023c006e04a040686c8a32a4f8512ceddb7070b0f2a111c`.

Son referencias del checkout, no una consulta actual al H200. El notebook 05 identifica XGBoost como champion.
No se dispone aquí de los pesos, firma completa exportada ni registry remoto. Copiar JSON y corridas no copia el modelo.

## Contrato que debe conservarse

- SSD-día MC1; target TARGET_30D con horizonte de 30 días y seguimiento completo.
- Ventana útil de acierto 7–30 días; episodios de 30 días, no una decisión independiente por fila para las métricas por evento.
- Selección por PR-AUC por evento, operación F0.5 por evento; costo por 1.000 SSD-mes con C_FP=1 y C_FN=k.
- Train/CV enero 2018–septiembre 2019; embargo octubre; test noviembre 2019. No reutilizar test como holdout supuestamente nuevo.
- La representación R y las features derivadas se seleccionan en `training/src/pipeline.py`; no duplicar preprocessing en API.
- El modelo completo se registró con `mlflow.sklearn.log_model`, `code_paths=[.../src]`, firma e input_example.
- Para probabilidad usar `predict_proba(... )[:, 1]` como notebook 06. No asumir que `pyfunc.predict` devuelve probabilidades.
- Leer `tau_operacion` del run de la versión cargada. No inventar 0.5 ni derivarlo de los scores del lote de prueba.
- `registrar_corrida` admite `fase=reentrenamiento`. Para una nueva versión conserva la firma del champion y registra la semilla, linaje, motivo y ventana.

## Exportación pendiente desde H200

1. Resolver alias y guardar versión/run_id; descargar artefacto completo MLflow (MLmodel, pickle, code/, requirements/entorno).
2. Exportar firma, input_example, orden de features, metadata, `tau_operacion`, hiperparámetros, métricas CV y baseline de negocio real con su umbral/estado aprendido.
3. Exportar fixture usando `mlflow.sklearn.save_model`; conservar código custom y entorno compatible. Verificar carga CPU antes de asumir portabilidad desde CUDA.
4. Extraer muestra fija con historiales completos por SSD y labels maduros; registrar SU propia métrica de referencia y tolerancia. La PR-AUC del test completo no es la métrica de una muestra arbitraria.
5. Conservar manifiesto dataset/hash, SQL/tabla OBT y vínculo Gold; exportar distribución train para PSI/KS/chi² sin leer test para calibrarla.
6. Probar carga y probabilidad equivalentes al H200. Fijar dependencias de inferencia usando artefacto/lock, no instalar todo RAPIDS en FastAPI por defecto.

## Conexión y persistencia

El servicio `mlflow` del Compose arranca con el resto MLflow **3.1.1** (misma versión que PSet 3) usando el Dockerfile heredado y SQLite local como patrón de PSet 2.
El H200 usaba Postgres y volumen de artefactos. La base nueva está VACÍA; un bind mount vacío no migra Postgres ni los aliases.
La fuente elegida es H200: `MLFLOW_TRACKING_URI` y `MLFLOW_REGISTRY_URI` apuntan a `http://172.28.230.10:5050`. No se migra el registro.
`MLFLOW_MODEL_NAME=ssd-failure-modelo` y `MLFLOW_MODEL_ALIAS=champion` construyen `MODEL_URI` en Compose.
Al implementar inferencia, cargar el artefacto remoto implica descargarlo al runtime de serving; esto no mueve el registro ni requiere reentrenar.
En macOS, `localhost` del contenedor es el contenedor; un túnel loopback del host requiere configurar acceso desde Docker de forma explícita.
Al registrar una exportación en un registry nuevo pueden cambiar versiones y run_ids: guardar mapeo de procedencia, no afirmar que serán 5 y 6.
Nunca montar la base SQLite 2.17.2 original de PSet 2 como si ya estuviera migrada a 3.1.1.

## Cambio de versión

Diseño pendiente: resolver `champion` a versión inmutable; cargar modelo, esquema y umbral como una unidad, validar y cambiar de forma atómica.
Mantener el último modelo válido si falla una recarga y exponer esa situación. `/modelo` debe reflejar la versión realmente usada.
Rollback mueve el alias a la versión anterior y dispara recarga/reinicio de proceso sin rebuild. Auditar versión por predicción.
El fallback versionado es `pset3-dummy-prior`. Tras instalar el bundle ajustado `regla_R_198`, la API lo prefiere y publica su identidad en salud, modelo y predicciones.
