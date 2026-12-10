#!/usr/bin/env bash
# Despliega la API de inferencia en el H200 desde la laptop.
#
# Copia al H200 solo los archivos de la imagen, tomados del commit HEAD (no del árbol de
# trabajo), construye la imagen con ese commit en la etiqueta y levanta
# docker-compose.api-h200.yml. Al final espera /salud y muestra /modelo.
#
# Uso, desde cualquier lugar del repositorio:
#   PSET4_H200_HOST=172.28.230.10 PSET4_H200_USER=<usuario> src/res/docker/desplegar_api_h200.sh
#
# Variables opcionales:
#   PSET4_H200_SSH         comando ssh (por defecto "ssh"); p. ej. "ssh -S <socket de control>"
#   PSET4_API_REMOTE_DIR   directorio bajo el HOME remoto (por defecto pset4-api)
#   API_PORT               puerto loopback en el H200 (por defecto 8000)
#   PSET4_H200_MLFLOW_URI  registro MLflow visto desde el H200 (por defecto http://127.0.0.1:5050)
#   MLFLOW_MODEL_NAME, MLFLOW_MODEL_ALIAS, FORCE_FALLBACK
set -euo pipefail

host=${PSET4_H200_HOST:?indicar PSET4_H200_HOST}
user=${PSET4_H200_USER:?indicar PSET4_H200_USER}
read -r -a ssh_cmd <<< "${PSET4_H200_SSH:-ssh}"
remote_dir=${PSET4_API_REMOTE_DIR:-pset4-api}
port=${API_PORT:-8000}
mlflow_uri=${PSET4_H200_MLFLOW_URI:-http://127.0.0.1:5050}
model_name=${MLFLOW_MODEL_NAME:-ssd-failure-modelo}
model_alias=${MLFLOW_MODEL_ALIAS:-champion}
force_fallback=${FORCE_FALLBACK:-false}

if [[ ! $remote_dir =~ ^[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*$ || $remote_dir == *..* ]]; then
  echo "PSET4_API_REMOTE_DIR debe ser una ruta simple relativa al HOME remoto" >&2; exit 2
fi

pset4=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
cd "$pset4"
prefix=$(git rev-parse --show-prefix)
commit=$(git rev-parse HEAD)
short=${commit:0:7}
paths=(
  docker-compose.api-h200.yml
  src/res/docker/custom-images/Dockerfile.pset4.api
  src/res/config/api/requirements.txt
  src/main/python/api
  src/main/python/operational
  src/res/models/fallback
)

if [[ -n $(git status --porcelain -- "${paths[@]}") ]]; then
  echo "Aviso: hay cambios sin commit en archivos de la API; se despliega HEAD ($short), no el árbol de trabajo." >&2
fi

echo "Copiando $short a $user@$host:~/$remote_dir" >&2
git -C "$(git rev-parse --show-toplevel)" archive --format=tar "HEAD:$prefix" "${paths[@]}" |
  "${ssh_cmd[@]}" "$user@$host" "mkdir -p ~/$remote_dir && cat > ~/$remote_dir/src.tar"

echo "Construyendo y levantando pset4-api-h200:$short" >&2
"${ssh_cmd[@]}" "$user@$host" bash -s -- "$remote_dir" "$commit" "$port" "$mlflow_uri" \
  "$model_name" "$model_alias" "$force_fallback" <<'REMOTE'
set -euo pipefail
dir=$HOME/$1
mkdir -p "$dir/transactions" "$dir/logs"
rm -rf "$dir/src.nuevo"
mkdir "$dir/src.nuevo"
tar -xf "$dir/src.tar" -C "$dir/src.nuevo"
rm "$dir/src.tar"
echo "$2" > "$dir/src.nuevo/COMMIT"
rm -rf "$dir/src"
mv "$dir/src.nuevo" "$dir/src"
cd "$dir/src"
export API_GIT_COMMIT=$2 API_IMAGE=pset4-api-h200:${2:0:7} API_PORT=$3 PSET4_H200_MLFLOW_URI=$4 \
  MLFLOW_MODEL_NAME=$5 MLFLOW_MODEL_ALIAS=$6 FORCE_FALLBACK=$7 \
  API_UID=$(id -u) API_GID=$(id -g) \
  API_TRANSACTIONS_DIR_HOST=$dir/transactions API_LOGS_DIR_HOST=$dir/logs
compose=(docker compose -p "$(id -un)-pset4-api" -f docker-compose.api-h200.yml)
"${compose[@]}" build api
"${compose[@]}" up -d --force-recreate api
for _ in $(seq 1 60); do
  curl -fsS -m 2 "http://127.0.0.1:$3/salud" >/dev/null 2>&1 && break
  sleep 2
done
echo "salud:  $(curl -fsS -m 5 "http://127.0.0.1:$3/salud")"
echo "modelo: $(curl -fsS -m 5 "http://127.0.0.1:$3/modelo")"
"${compose[@]}" ps
REMOTE

echo "Listo. Desde la laptop: ssh -NT -L $port:127.0.0.1:$port $user@$host  ->  http://localhost:$port/docs" >&2
