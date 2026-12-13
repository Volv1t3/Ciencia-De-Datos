#!/usr/bin/env bash
# Ejecutado como el usuario SSH en H200. stdout se reserva para el tar de resultados.
set -euo pipefail
project=$1
container=$2
gpu=$3
revision=$4
job=$5
[[ $project == /* && $container =~ ^[[:alnum:]_][[:alnum:]_.-]*$ &&
   $revision =~ ^[a-f0-9]{40}$ && $job =~ ^[a-f0-9]{24}$ ]] || exit 2
[[ $(git -C "$project" rev-parse HEAD) == "$revision" ]] || {
  echo 'El H200 tiene otro commit. Sincronizar el SHA solicitado.' >&2
  exit 2
}
uid=$(id -u)
gid=$(id -g)
[[ $uid != 0 ]] || { echo 'Ejecutar el entrenador con el usuario SSH propio.' >&2; exit 2; }
labels=$(docker inspect --format '{{index .Config.Labels "org.pset4.role"}}:{{index .Config.Labels "org.pset4.gpu-id"}}:{{index .Config.Labels "org.pset4.commit"}}:{{.Config.User}}' "$container")
[[ $labels == "h200-retraining:$gpu:$revision:$uid:$gid" ]] || {
  echo 'El contenedor no corresponde al entrenador propio, GPU y SHA solicitados.' >&2
  exit 2
}

umask 077
base="$project/src/res/operational/h200-jobs/$job"
mount="/workspace/h200-jobs/$job"
mkdir -p "$base"
incoming=$(mktemp "$base/request.XXXXXX")
trap 'rm -f "$incoming"' EXIT
cat > "$incoming"
if ! ln "$incoming" "$base/request.json" 2>/dev/null; then
  cmp -s "$incoming" "$base/request.json" || {
    echo 'El identificador remoto ya recibió otra solicitud.' >&2
    exit 2
  }
fi

result="$base/result"
state="$result/state.json"
if ! grep -q '"status":"done"' "$state" 2>/dev/null; then
  # Docker conserva el proceso al cerrar SSH. El lock del entrenador deduplica los arranques.
  if ! docker exec -d "$container" bash -c '
      exec python -m retraining.reentrenar train --request "$1/request.json" --result "$1/result" >> "$1/trainer.log" 2>&1
    ' trainer "$mount"; then
    exit 75
  fi
fi
for (( poll=0; poll<8640; poll++ )); do
  if grep -q '"status":"done"' "$state" 2>/dev/null; then
    files=(request.json state.json comparison.json champion.json challenger.json run.json)
    if [[ -d $result/fallback ]]; then files+=(fallback); fi
    tar -C "$result" -cf - "${files[@]}"
    exit
  fi
  if grep -q '"status":"failed"' "$state" 2>/dev/null; then
    echo "Falló el intento remoto $job. Revisar el trainer.log en su directorio de trabajo." >&2
    exit 1
  fi
  if (( poll == 12 )) && [[ ! -f $state ]]; then
    echo "El intento $job aún no publicó estado. Revisar trainer.log." >&2
    exit 75
  fi
  sleep 10
done
exit 75
