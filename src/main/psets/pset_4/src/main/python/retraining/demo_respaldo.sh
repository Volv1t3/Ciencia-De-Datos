#!/usr/bin/env bash
# Ejecutar desde pset_4 con la regla instalada y la API levantada.
set -euo pipefail
base=${API_BASE_URL:-http://127.0.0.1:8000}
compose=(docker compose --env-file "${PSET4_ENV_FILE:-src/res/env/.env}")
post() {
  python3 -c 'import json; print(json.dumps(json.load(open("tests/fixtures/prediction_regression.json"))["inputs"][0]))' |
    curl -fsS "$base/predecir" -H 'Content-Type: application/json' --data-binary @-
}
restart_api() {
  FORCE_FALLBACK="$1" "${compose[@]}" up -d --no-deps --no-build --force-recreate api >&2
  curl -fsS --retry 20 --retry-connrefused --retry-delay 1 "$base/salud" >/dev/null
}
check() {
  python3 -c 'import json,sys; d=json.load(sys.stdin); assert d.get("fallback") == (sys.argv[1] == "true"), d; assert sys.argv[1] == "false" or d.get("nombre_fallback", d.get("nombre")) == "regla_R_198", d; print(d)' "$1"
}
curl -fsS "$base/modelo" | check false
post | check false
trap 'restart_api false' EXIT
restart_api true
curl -fsS "$base/modelo" | check true
curl -fsS "$base/salud" | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["fallback_activo"] == "regla_R_198", d; print(d)'
post | check true
restart_api false
trap - EXIT
curl -fsS "$base/modelo" | check false
post | check false
