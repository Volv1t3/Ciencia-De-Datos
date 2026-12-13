# Pendientes para el video de la demo

Estado al 2026-12-10. El enunciado (p. 8) pide un video de máximo 7 minutos con siete escenas. Ninguna está grabada. Lo de Snowflake (ingesta, dbt, OBT y credenciales) lo lleva otra persona del equipo y aquí solo se anota como dependencia.

## Decisiones tomadas

- **API en el H200.** La demo usa la API desplegada junto al registro MLflow, por túnel SSH. Ver [api_h200.md](../evidencia/api_h200.md).
- **Kestra y el tablero en una laptop**, por ahora. Llevarlos al H200 requiere los cambios de la sección [Todo en el H200](#todo-en-el-h200).
- **Rollback con el champion real** (5 → 6 → 5), solo durante la grabación y avisando antes al equipo.
- **Reentrenamiento sin forzar el resultado.** v7 no es elegible (mejora 9,10 frente a un margen de 64,48), así que la pausa debería terminar en rechazo con su motivo. Ver [reentrenamiento.md](../evidencia/reentrenamiento.md).

## Escenas

| # | Escena | Estado | Responsable | Qué falta |
|---|---|---|---|---|
| 1 | Levantar la infraestructura con `docker compose` | 🟡 | Equipo + Snowflake | `.env` con credenciales reales. Ensayar un `up` completo, nunca hecho tras la reorganización del PSet 4, y medir cuánto tarda |
| 2 | Ingesta → OBT con Kestra, dbt y Spark | 🔴 | Snowflake | Correrla una vez de punta a punta en el PSet 4. Para el video, una partición chica. `snowpark-connect` necesita la imagen local `pset_2-snowpark-connect:latest` |
| 3 | Predicción válida y entrada inválida (422) | 🟢 | Equipo | Funciona en el H200 con el champion v5. Preparar los dos `curl` (o `/docs`) con una entrada válida y una con un campo mal |
| 4 | Rollback de versión | 🟡 | Equipo | Script 5 → 6 → 5 sobre `champion` mostrando `/modelo` después de cada cambio (la API recarga en menos de 60 s). Ya probado con alias aislado: [promocion_y_rollback.md](../evidencia/promocion_y_rollback.md) |
| 5 | El lote con deriva dispara una alerta | 🟡 | Equipo + Snowflake | La alerta de edad sale solo en el lote 5. Los lotes limpios tienen alertas de otras features: resolverlas o presentarlas como falsas alarmas documentadas. `monitoreo.yml` escribe en `MONITOREO` de Snowflake |
| 6 | Reentrenamiento con pausa de aprobación y decisión | 🔴 | Equipo + fteran | Ver [Reentrenamiento](#reentrenamiento). Nunca corrió por Kestra con la pausa real |
| 7 | Interruptor de respaldo | 🟡 | Equipo + fteran | Exportar la regla `regla_R_198` y montarla en la API. Sin ella, el respaldo de la imagen (`pset3-dummy-prior`) emite cero alertas. El switch (`FORCE_FALLBACK`) y `demo_respaldo.sh` ya existen |
| — | Enlace del video en el memo | 🟢 | Equipo | https://www.youtube.com/watch?v=TDwT9RTv42I, en el encabezado del memo |

## Reentrenamiento

Kestra (`reentrenamiento.yml`) decide con la política de [politica.yml](../../src/res/config/retraining/politica.yml) y, si corresponde, el `retraining-worker` entra por SSH al H200 y ejecuta `remote_job.sh` en el contenedor entrenador. El entrenamiento del 7/12 tardó 11 minutos.

Ya listo en el H200:

- Checkout propio fijado al commit `98e7fa4` y archivo de variables privado fuera del repositorio.
- Contenedor entrenador de [docker-compose.h200.yml](../../docker-compose.h200.yml) con la imagen del Jupyter PSet 3 fijada por ID, GPU 1 y el UID de la cuenta SSH. Verificados: mlflow 3.1.1, scikit-learn 1.6.1, xgboost 3.0.2 con CUDA, entrenamiento de prueba en GPU, MLflow (champion v5) y las etiquetas que exige `remote_job.sh`.

Falta:

1. **Acceso a los datos.** El snapshot está en `/home/fteran/pset3_datos` y la cuenta del entrenador no puede leerlo. Sin `setfacl` en el servidor, lo mínimo sin sudo es que fteran ejecute:
   ```bash
   chmod o+x /home/fteran /home/fteran/pset3_datos
   chmod -R o+rX /home/fteran/pset3_datos/obt_mc1 /home/fteran/pset3_datos/cache_R
   ```
   Esto deja esas dos carpetas legibles para cualquier usuario del servidor que conozca la ruta. Para limitarlo a una cuenta, un admin tiene que instalar `acl`.
   No leer `/datos` desde el contenedor antes de ese permiso: el grupo `conda` (gid 1001) que necesita la imagen coincide con el gid de esos archivos en el host.
2. **Preflight** (`preflight_h200.py`) en verde: lectura de todos los archivos y hash del snapshot igual al del champion v5.
3. **Llave SSH para Kestra.** `ejecutor.py` exige llave (`BatchMode=yes`) y la cuenta hoy entra con contraseña. Crear una llave exclusiva y agregarla a `authorized_keys` de la cuenta en el H200.
4. **Kestra configurado** con `RETRAINING_EXECUTOR=ssh`, las variables `PSET4_H200_*` y el mismo `TRAINING_GIT_COMMIT` del checkout del H200.
5. **Un ciclo completo** sobre el lote 5 alterado, con pausa y dictamen registrado, siguiendo [reentrenamiento.md §4](../evidencia/reentrenamiento.md).

## Respaldo R_198

La exportación es manual y se hace una vez, donde están los datos: `python -m retraining.respaldo` dentro del entrenador, después del permiso de fteran. Deja `regla_R_198/`, que se copia a `src/res/operational/fallback/` del lado de la API. En el video el interruptor es solo de la API: reiniciar con `FORCE_FALLBACK=true`, mostrar `"fallback": true` en `/predecir` y volver.

El compose de la API en el H200 ([docker-compose.api.yml](../../docker-compose.api.yml)) todavía no monta ese directorio: agregarlo junto con `FALLBACK_EXPORTED_DIR`.

## Todo en el H200

Si se decide correr también Kestra y el tablero en el H200, el `docker-compose.yml` principal no sirve tal cual:

- Cuatro servicios buscan MLflow en `host.docker.internal:5050`, que en Linux no llega al loopback donde escucha el registro. Pasarlos a red del host o exponer MLflow en la red de Docker.
- El servicio `api` choca con la API ya desplegada en el puerto 8000.
- La imagen `pset_2-snowpark-connect:latest` no existe en el H200.
- Kestra monta `/var/run/docker.sock`: en un servidor compartido equivale a root.

Los puertos del compose (Kestra, Grafana, Prometheus, dbt, Spark) están libres en el H200.

## Limpieza pendiente

- 10 predicciones de prueba del 2026-12-10 en `~/pset4-api/transactions/pending/` de la cuenta que desplegó la API. Son los casos del fixture de regresión, no datos reales. Borrarlas antes de conectar cualquier ingesta a Snowflake.
