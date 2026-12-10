# API de inferencia en el H200

La API de FastAPI corre en el H200 (`DGX-H200-USFQ`, `172.28.230.10`), en el mismo servidor que el registro MLflow. Sirve el modelo `models:/ssd-failure-modelo@champion` sin túnel hacia MLflow. La laptop accede por un túnel SSH a la API.

Despliegue verificado el 2026-12-10 con el commit `dccc554`. El código de la API y de `operational` es idéntico al de `730b1f2`.

## Arquitectura

```
laptop ──ssh -L 8000──▶ H200 127.0.0.1:8000  (contenedor API, red del host)
                                 │
                                 └──▶ 127.0.0.1:5050  MLflow (proyecto fteran-pset3, --serve-artifacts)
```

- **Red del host.** MLflow solo publica `127.0.0.1:5050` en el H200. Con `network_mode: host`, el contenedor llega a MLflow por loopback. No hace falta `host.docker.internal`, que en Linux apunta al puente de Docker y no al loopback.
- **Solo loopback.** El servidor es compartido por varias cuentas y servicios. Por eso uvicorn escucha en `127.0.0.1:8000` y no se publica ningún puerto. Exponer la API a la red sería una decisión aparte.
- **Artefactos por HTTP.** MLflow corre con `--serve-artifacts`, así que la API descarga el pipeline por la API REST y no necesita montar `/mlartifacts`.
- **Respaldo.** La API usa la regla empaquetada en la imagen (`/app/fallback`). La regla exportada `regla_R_198` del compose de la laptop no se monta en el H200.
- **Recarga.** La API consulta el alias cada 60 s, igual que en la laptop. Un nuevo champion se sirve sin redesplegar.

Archivos:

| Archivo | Rol |
|---|---|
| [`docker-compose.api-h200.yml`](../../docker-compose.api-h200.yml) | Servicio `api` para el H200: red del host, loopback, uid/gid de la cuenta SSH y etiqueta con el commit |
| [`src/res/docker/desplegar_api_h200.sh`](../../src/res/docker/desplegar_api_h200.sh) | Desde la laptop: copia HEAD, construye la imagen `pset4-api-h200:<sha>`, levanta el servicio y verifica `/salud` y `/modelo` |

En el H200, todo vive bajo `~/pset4-api/` de la cuenta que despliega:

| Ruta | Contenido | Redespliegue |
|---|---|---|
| `src/` | Archivos de la imagen y `COMMIT` | Se reemplaza |
| `transactions/pending/` | Auditoría JSONL de cada predicción | Se conserva |
| `logs/api.jsonl` | Logs estructurados con MDC | Se conserva |

## Desplegar o actualizar

Desde la laptop, con el commit que se quiere servir en HEAD:

```bash
cd src/main/psets/pset_4
PSET4_H200_HOST=172.28.230.10 PSET4_H200_USER=<usuario> src/res/docker/desplegar_api_h200.sh
```

El script despliega el commit, no el árbol de trabajo, y avisa si hay cambios sin commit en archivos de la API. El proyecto Compose se llama `<usuario>-pset4-api`, así que cada cuenta tiene su propio contenedor. Si el puerto 8000 está ocupado por otra persona, usar `API_PORT=<otro>`.

La cuenta necesita pertenecer al grupo `docker` del H200. Si la cuenta entra con contraseña, conviene reusar una sola conexión: abrirla con `ssh -fN -o ControlMaster=yes -o ControlPath=/tmp/h200.sock <usuario>@172.28.230.10` y pasar `PSET4_H200_SSH="ssh -S /tmp/h200.sock"`.

## Usar desde la laptop

```bash
ssh -NT -L 8000:127.0.0.1:8000 <usuario>@172.28.230.10
curl localhost:8000/salud
open http://localhost:8000/docs
```

Si ya hay una API local en el 8000, usar `-L 8001:127.0.0.1:8000`.

## Operar en el H200

```bash
cd ~/pset4-api/src
docker compose -p "$(id -un)-pset4-api" -f docker-compose.api-h200.yml ps
docker compose -p "$(id -un)-pset4-api" -f docker-compose.api-h200.yml logs -f api
docker inspect "$(id -un)-pset4-api-api-1" --format '{{index .Config.Labels "org.pset4.commit"}}'
```

Para detenerla:

```bash
docker rm -f "$(id -un)-pset4-api-api-1"
```

El servicio usa `restart: unless-stopped`, así que vuelve sola tras reiniciar Docker o el servidor.

## Verificación (2026-12-10)

| Prueba | Resultado |
|---|---|
| `/salud` | `estado=disponible`, `modelo_cargado=true`, `fallback_activo=null` |
| `/modelo` | `ssd-failure-modelo` v5, alias `champion`, run `ee39486d8f394a31898a059488f704eb`, τ = 0.8350576 |
| Healthcheck del contenedor | `healthy` |
| Escucha | solo `127.0.0.1:8000` |
| `/predecir` con los 5 casos de `tests/fixtures/prediction_regression.json`, por el túnel | 5/5 coinciden con tolerancia 1e-6, todos `operacion_normal`, `fallback=false`, 46–109 ms de ida y vuelta |
| `/docs` por el túnel | 200 |

El fixture guarda el mismo `run_id` que el champion servido. La coincidencia confirma que el H200 reproduce las probabilidades del modelo registrado. No mide desempeño, porque esas entradas no traen etiquetas.

Al cargar, XGBoost avisa que cambia de `grow_gpu_hist` a CPU. La imagen no tiene CUDA y el loader fija `device=cpu`, así que el aviso es esperado.

## Límites

- **Auditoría sin ingesta.** En el H200 no corre Kestra, así que nadie ingiere `transactions/pending/` a Snowflake. Las 10 transacciones del 2026-12-10 son pruebas de esta verificación. Para llevarlas a Snowflake hay que copiarlas a `src/res/operational/transactions/pending/` de la laptop, donde las toma `predicciones_replay.yml`.
- **Dependencia de MLflow ajeno.** MLflow y su Postgres pertenecen al proyecto Docker `fteran-pset3`. Si se detienen, la API sigue respondiendo con la regla de respaldo, y `/salud` lo indica con `fallback_activo`.
- **Sin Prometheus ni Grafana.** El stack de monitoreo sigue en la laptop y no hace scrape del H200. `/metrics` está disponible por el túnel.
- **Imagen local.** La imagen se construye en el H200 y no se descarga de GHCR, porque el CD solo publica desde la rama por defecto.
