# Reentrenamiento del PSet 4

## Política y evidencia disponible

Se fijó **k=20** antes de comparar. El presupuesto registrado del champion (2,545768 alertas por 1.000 SSD-mes) coincide con el presupuesto de CV de k=12..21 en `src/res/config/registry/costo_por_pliegue.csv`. k=20 es el escenario que reporta el memo del PSet 3. `politica.yml` exige dos prefijos maduros consecutivos con costo servido mayor que `1.000 × k × eventos / exposición` o caída de PR-AUC cuando la referencia de CV es comparable. Se requieren 20 eventos anticipables por prefijo. Una medición desconocida rompe la racha. El disparo de calendario requiere ocho lotes maduros evaluados desde el último ajuste completado de la simulación. El PSI activa diagnóstico de entradas. Las decisiones, incluidas las negativas, quedan en `decision.json`.

El [replay de la política](decision_reentrenamiento_2048ssd.json) usa evaluaciones archivadas de Snowflake. Cada cálculo consume el prefijo que ya habría madurado según `available_on`. El archivo original materializó todos los prefijos el 30 de diciembre simulado. El 21 de diciembre, lote 5, y el 27 de diciembre, lote 7, la decisión fue `sin_disparador` en ambos escenarios. El 30 de diciembre la decisión fue `calendario`, con lotes 1–8. Hubo 8–10 eventos en los prefijos. Los tests cubren alerta económica, ajuste, registro y alias, comparación, dictamen y recarga con MLflow SQLite y datos sintéticos de 419 columnas. También cubren reconexión con un binario SSH simulado.

Entrenamiento expansivo desde el 2018-01-03 hasta inicio del holdout menos 31 días. Fallan pocos SSD y conservar historia conserva eventos. Para el lote 5 del 19 al 21 de noviembre, el último día admisible es el **19 de octubre**. Los datos nuevos respecto al champion histórico vienen de octubre. Los días de noviembre comparten el horizonte de su target con el holdout. Se usa el snapshot completo con etiquetas, se entrenan todos los discos con algún positivo y se submuestrean SSD sanos según la configuración registrada. El holdout usa toda la población del snapshot para esas fechas y recibe exactamente el mismo aumento de 365 días en la edad para ambos modelos. La firma y la preparación se conservan. Se aplica el gate económico y siempre se abre el dictamen humano, incluso cuando la mejora queda por debajo del margen.

## Ejecución real en H200 (7 de diciembre de 2026)

El entrenador corrió en el entorno Jupyter del PSet 3, con el commit `7d7c513` y el snapshot existente. Se lanzó a mano, sin Kestra ni el ejecutor SSH. El almacén de la simulación `nov2019_2048ssd_20261202` se reconstruyó desde la evidencia archivada y el contrato se leyó del alias `champion`. El disparo fue `calendario`, con el lote 5 alterado como holdout y entrenamiento hasta el 2019-10-19. Detalle en [reentrenamiento_h200_20261207.json](reentrenamiento_h200_20261207.json).

| Lote 5, k=20, 508 eventos | Alertas | Aciertos | Costo por 1.000 SSD-mes |
|---|---|---|---|
| Champion v5, presupuesto de CV | 41 | 0 | 631,72 |
| Challenger v7, presupuesto de CV | 41 | 7 | 622,61 |
| Champion v5, umbral servido | 308 | 16 | 627,44 |
| No actuar | 0 | 0 | 629,18 |

La mejora fue 9,10 y el margen exigido 64,48, por lo que v7 no es elegible (`insufficient_economic_improvement`). `challenger` pasó de v6 a v7 y `champion` sigue en v5. El dictamen humano no se ha registrado.

**Limitación de la regla.** Cuando ambos modelos comparten perfil de CV, el margen es la desviación del costo del champion entre pliegues, dominada por el cambio en la tasa de fallas. En este lote, 41 aciertos en 41 alertas mejorarían el costo en 53,32, menos que el margen: ningún reentrenamiento con esta configuración podía ser elegible. La regla no se modificó tras ver el resultado. Su revisión queda pendiente de decisión del equipo.

## Búsqueda de mejoras

El criterio se fijó antes de ver resultados: elegir por PR-AUC por evento en los cuatro pliegues del PSet 3, entre las variantes que superan al champion en al menos tres, y confirmar una vez en octubre de 2019 entrenando hasta el 31 de agosto. La configuración del champion reprodujo los valores por pliegue del PSet 3. Un primer arranque se descartó por un error en el muestreo de columnas, con el protocolo sin cambios. Detalle en [mejora_modelo_20261207.json](mejora_modelo_20261207.json).

| | Champion | Elegida por la regla | Solo recencia (secundaria) |
|---|---|---|---|
| PR-AUC en CV | 0,0205 | 0,0263 | 0,0238 |
| Costo en CV, k=20, presupuesto propio | 124,24 | 124,52 | 123,78 |
| PR-AUC en octubre | 0,0145 | 0,0166 | 0,0139 |
| Aciertos / alertas en octubre | 36 / 411 | 45 / 428 | 29 / 429 |
| Costo en octubre, k=20 | 177,49 | 176,47 | 178,47 |

La elegida combina peso por recencia (vida media de 180 días), 50 % de SSD sanos, sin balanceo de clases y promedio de cinco semillas. En octubre, el bootstrap pareado por disco da un IC 95 % de +0,0002 a +0,0038 para la diferencia de PR-AUC, de −2 a +20 para los aciertos y de −2,33 a +0,26 para el costo. Ordena mejor, pero no demuestra menor costo, y en agosto–septiembre acertó 12 eventos frente a 54 del champion con el mismo presupuesto. No se registró en MLflow. La variante secundaria se añadió antes de ver octubre y no se confirmó. Quitar la edad del disco empeoró la PR-AUC de CV (0,0197). Octubre ya quedó usado como confirmación.

Quedan pendientes el ciclo completo por Kestra con pausa real, el dictamen, el humo CUDA→CPU en la imagen, las exportaciones y la publicación por CD.

## 1. H200 · preflight de solo lectura

En H200, como usuario SSH y desde el directorio de trabajo propio previsto, definir estas variables de valores privados. Se puede ejecutar este primer paso desde la laptop con el script por stdin en una sesión SSH autenticada, o desde una copia local del script disponible en el servidor.

```bash
export PSET4_H200_DATOS_DIR='<ruta ya existente y autorizada por su dueño>'
export PSET4_H200_IMAGE='<imagen GPU PSet 3 verificada>'
export PSET4_H200_CONTAINER='<nombre exclusivo del contenedor>'
export PSET4_H200_GPU_ID='<índice o UUID acordado>'
export PSET4_H200_UID="$(id -u)" PSET4_H200_GID="$(id -g)"
export PSET4_H200_MLFLOW_URI=http://127.0.0.1:5050
export PSET4_H200_MIN_GPU_MIB=81920 PSET4_H200_MIN_DISK_GIB=20
python3 /ruta/al/preflight_h200.py
```

El script verifica, sin sudo, que sean legibles todos los Parquet del manifiesto y la caché `cache_R`, y que ambos hashes declarados coincidan con `c0b1ea5c055579e01023c006e04a040686c8a32a4f8512ceddb7070b0f2a111c`. Para verificar los bytes del snapshot, configurar `PSET4_H200_REHASH_SNAPSHOT=true` para ese comando. También comprueba memoria libre en la GPU seleccionada, espacio, imagen, nombre propio y los aliases `champion=v5` y `challenger=v7` con sus runs exactos. El dueño del PSet 3 debe conceder acceso de lectura al UID/GID indicado. El directorio existente se monta en solo lectura. El preflight consulta el MLflow local del H200 y, si detecta permisos insuficientes o un alias cambiado, termina antes de iniciar el contenedor.

## 2. H200 · sincronizar SHA y arrancar el entrenador propio

Una vez revisado, publicado y disponible el commit aprobado, ejecutar en H200. Las variables del preflight siguen exportadas.

```bash
export TRAINING_GIT_COMMIT='<SHA completo de 40 caracteres>'
export PSET4_H200_CHECKOUT='<directorio nuevo bajo la cuenta SSH>'
git clone --no-checkout '<URL autorizada del repositorio>' "$PSET4_H200_CHECKOUT"
git -C "$PSET4_H200_CHECKOUT" fetch origin "$TRAINING_GIT_COMMIT"
git -C "$PSET4_H200_CHECKOUT" switch --detach "$TRAINING_GIT_COMMIT"
cd "$PSET4_H200_CHECKOUT/src/main/psets/pset_4"
python3 src/main/python/retraining/preflight_h200.py
install -d -m 700 src/res/operational/h200-jobs
docker compose -f docker-compose.h200.yml config --quiet
docker compose -f docker-compose.h200.yml up -d --no-build trainer
docker compose -f docker-compose.h200.yml exec -T trainer python -c \
  'import mlflow, sklearn, xgboost; print(mlflow.__version__, sklearn.__version__, xgboost.__version__); assert mlflow.__version__ == "3.1.1"; assert sklearn.__version__ == "1.6.1"; assert xgboost.__version__ == "3.0.2"'
```

El proyecto aislado `pset4-h200-retraining` usa la imagen GPU como base instalada, una GPU, UID:GID del usuario SSH, y el loopback de MLflow mediante red host. Trabaja en su directorio de resultados. El lock PSet 3 registra MLflow 3.1.1 y scikit-learn 1.6.1, iguales a la API. XGBoost aparece como ruta de build Conda sin número explícito en ese lock. El champion exportado declara XGBoost 3.0.2, igual a la API. Verificar la versión real de la imagen con el comando anterior y resolver cualquier diferencia antes del ciclo.

## 3. Laptop · conectar y preparar Kestra

Abrir el túnel en una terminal. Usar el host y usuario autorizados. El proceso de entrenamiento utiliza además una conexión SSH independiente con una llave de la cuenta, host key verificada, `BatchMode=yes` y comprobación estricta. Montar los archivos privados `id_ed25519` y `known_hosts` en el directorio indicado por `PSET4_SSH_DIR_HOST`.

```bash
ssh -NT -L 127.0.0.1:5050:127.0.0.1:5050 "${PSET4_H200_USER}@${PSET4_H200_HOST}"
```

En otra terminal, desde el PSet 4 de la laptop, usar `RETRAINING_EXECUTOR=ssh` en el archivo de entorno y completar las variables `PSET4_H200_*` con los del paso anterior. `PSET4_H200_PROJECT_DIR` es la ruta absoluta que termina en `src/main/psets/pset_4` en H200. `MLFLOW_TRACKING_URI` y `MLFLOW_REGISTRY_URI` deben apuntar al túnel desde los contenedores. Para transferir también la regla del PSet 3, configurar `RETRAINING_EXPORT_RULE=true` antes de crear el intento.

```bash
export TRAINING_GIT_COMMIT='<mismo SHA aprobado>'
docker compose --env-file src/res/env/.env up -d --build retraining-worker api transactions-ingestion kestra
curl -fsS http://127.0.0.1:8000/modelo
docker compose --env-file src/res/env/.env ps
```

Importar los YAML `predicciones_replay`, `monitoreo`, `produccion_lotes` y `reentrenamiento` en Kestra 1.3.40. El trigger de flujo reacciona a `SUCCESS` en producción y recibe su `simulation_id`. El Schedule revisa los domingos a las 03:00 en Guayaquil. Usa la simulación por omisión del flujo, ajustar su input en el YAML para vigilar otra simulación. El reloj que gobierna labels es el del manifiesto histórico. Para un ensayo manual controlar primero el trigger automático en Kestra para que no consuma la oportunidad de calendario antes de escoger la ventana manual.

## 4. Ciclo en vivo sobre la deriva y resultados

1. Ejecutar `produccion_lotes` con un ID nuevo, `disk_limit=5000` y `runtime_container` igual al nombre de `transactions-ingestion` que muestra Compose. Conservar su contexto de ejecución y el lote alterado en Grafana. Verificar el aumento exacto de edad y la alerta correspondiente del lote 5.
2. Ejecutar manualmente `reentrenamiento` con ese ID, `scenario=drift`, `as_of=2019-12-21`, sin indicar holdout. Confirmar que el manifiesto delimita el lote 5 del 19 al 21 de noviembre. Si no hay racha con soporte, conservar el dictamen negativo. El aumento de cohorte mejora el soporte y la política sigue exigiendo caída. Para demostrar el entrenamiento con el mismo holdout alterado cuando solo dispara el calendario, ejecutar con `as_of=2019-12-30`, `holdout_batch=5` y una simulación que aún tenga los ocho lotes maduros sin ajuste completado. El reloj de decisión es del lote 8 y el conjunto comparado sigue siendo el lote 5.
3. Con la ejecución en pausa revisar los dos costos, el margen y el costo del umbral servido. Hacer el humo CUDA→CPU desde la laptop antes de someter el dictamen. Verificar la misma firma de 419 columnas y predicciones finitas.

   ```bash
   docker compose --env-file src/res/env/.env exec -T api python - \
     < src/main/python/retraining/verificar_cpu.py
   ```

4. En `dictamen`, completar `approve`, `approver` y `reason`. Elegible y aprobado cambia `champion`. Rechazo humano, rechazo por regla o vencimiento a 24 h conservan el alias y registran el resultado. Consultar `/modelo` tras el polling. Archivar los JSON del intento y del diario de alias. Al crear una simulación nueva, verificar la referencia de entrenamiento, la CV histórica heredada y el estado PSI `uncalibrated_after_retraining`.
5. Exportar corridas, subgrupos y negocio desde la laptop. El bundle regresado queda en `.../retraining-<id>/result/fallback`. Para instalarlo, copiar el directorio validado a `src/res/operational/fallback/regla_R_198` antes de recrear el API. La prueba de negocio usa el mismo bundle y las observaciones `R_198` de Snowflake.

   ```bash
   test -d src/res/operational/fallback/regla_R_198
   bash src/main/python/retraining/demo_respaldo.sh
   docker compose --env-file src/res/env/.env exec -T retraining-worker \
     python -m retraining.reentrenar export --output-dir /workspace/exports
   cp src/res/operational/exports/{corridas,reentrenamientos}.csv docs/
   docker compose --env-file src/res/env/.env exec -T retraining-worker \
     python -m retraining.negocio --simulation-id "$SIMULATION_ID" --scenario drift \
     > docs/evidencia/resultado_negocio_live.json
   docker compose --env-file src/res/env/.env exec -T retraining-worker \
     python -m retraining.etica --simulation-id "$SIMULATION_ID" --scenario drift \
     > docs/evidencia/subgrupos_live.json
   ```

   Para estos análisis montar el directorio de fallback compartido ya incluido en Compose. El notebook 08 toma el reporte vivo cuando existe. Capturar alertas, pausa y dictamen para el video. Verificar publicación GHCR después del merge y descargar la imagen por SHA con `API_IMAGE`.

## Reintentos y alternativa local

El coordinador guarda solicitud, comparación y dictamen en `src/res/operational/simulations/<simulación>/retraining-<intento>/`. El H200 recibe un JSON y conserva su estado en `src/res/operational/h200-jobs/` de su propio checkout. El proceso separado por Docker continúa si cae SSH. El retry se vuelve a adjuntar con la misma solicitud. Si se interrumpe el proceso de entrenamiento, inspeccionar el log, los runs y el estado antes de crear un nuevo intento. Una transición incierta requiere reconciliación del alias. El protocolo no reanuda el ajuste numérico a medio fit.

Para CPU local configurar `RETRAINING_EXECUTOR=local`, `RETRAINING_DEVICE=cpu` y `DATOS_DIR_HOST` con `obt_mc1` y `cache_R`. Si hay que preparar una caché local desde un snapshot existente, ejecutar:

```bash
docker compose --env-file src/res/env/.env exec -T retraining-worker python -m retraining.reentrenar cache
```

Sin snapshot local, ese comando extrae desde Snowflake mediante el conector PSet 3 y requiere sus credenciales. En H200 se conserva la caché existente. Ambos ejecutores llaman al mismo `python -m retraining.reentrenar train --request … --result …`.
