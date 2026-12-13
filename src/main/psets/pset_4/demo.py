#!/usr/bin/env python3
"""Demo PSet 4. En la H200: ~/demo.py 3 (o todas). En la laptop: python3 demo.py 3."""
import argparse
import json
import logging
import os
import re
import socket
import subprocess
import sys
import threading
import time
import warnings
from contextlib import contextmanager
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen


SCRIPT = Path(__file__).resolve()
ON_SERVER = SCRIPT == Path.home() / 'demo.py' and sys.argv[0] != '-'
ROOT = Path.home() / 'Ciencia-De-Datos/src/main/psets/pset_4' if ON_SERVER else SCRIPT.parent
API = os.getenv('API_BASE_URL', 'http://172.28.230.10:8000').rstrip('/')
MODEL = 'ssd-failure-modelo'
FEATURE = 'DAYS_SINCE_FIRST_SEEN'
SCENES = {'3': 'Predicción y validación', '4': 'Rollback 5 → 6 → 5',
          '5': 'Deriva de edad · lote 5', '6': 'Reentrenamiento y dictamen',
          '7': 'Interruptor de respaldo'}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def request(url, payload=None, expected=200):
    data = None if payload is None else json.dumps(payload).encode()
    try:
        response = urlopen(Request(url, data, {'Content-Type': 'application/json'}), timeout=20)
    except HTTPError as error:
        response = error
    with response:
        require(response.status == expected, f'{url}: HTTP {response.status}, se esperaba {expected}')
        return json.load(response)


def example():
    return json.loads((ROOT / 'tests/fixtures/prediction_regression.json').read_text())['inputs'][0]


def predict(base, fallback=False):
    payload = example()
    result = request(base + '/predecir', payload)
    require(result['fallback'] is fallback, 'Estado de respaldo inesperado')
    print('POST /predecir · HTTP 200', json.dumps(result, indent=2, ensure_ascii=False))
    return result


def validation():
    print('API:', API, '· La predicción válida genera un registro de auditoría.')
    predict(API)
    payload = example()
    del payload[FEATURE]
    print(f'Quitamos el campo obligatorio {FEATURE}')
    error = request(API + '/predecir', payload, 422)
    missing = [item for item in error['detail'] if FEATURE in item['loc'] and item['type'] == 'missing']
    require(missing, 'La API rechazó otro campo')
    print('POST /predecir · HTTP 422 ·', FEATURE, '→', missing[0]['msg'])


def drift(live):
    kestra = os.getenv('KESTRA_URL', 'http://localhost:8090').rstrip('/')
    default_execution = Path.home() / 'pset4-kestra/demo_drift_execution_id'
    if ON_SERVER:
        print('Abrir Kestra en la laptop: ssh -NT -L 8090:127.0.0.1:8090 h200', flush=True)
        print('UI: http://localhost:8090/ui/ · usuario aguaman@pset4.local', flush=True)
    paused = default_execution.read_text().strip() if default_execution.is_file() else '(lanzar Execute)'
    print(f'Paso manual en Kestra: {kestra}', flush=True)
    print('Flows -> ssd_failure_prediction.pset4 -> alerta_deriva_lote5', flush=True)
    print(f'Ejecucion: {paused}', flush=True)
    print('Mostrar evaluar_lote5 -> mostrar_contraste (Outputs) -> emitir_alerta (WARN).', flush=True)
    print('Contraste del lote 5: clean sin alerta de edad, drift con alerta.', flush=True)
    if live:
        url = os.getenv('MONITORING_URL', 'http://127.0.0.1:9108/metrics')
        with urlopen(url, timeout=10) as response:
            lines = response.read().decode().splitlines()
        print('Exportador en vivo:', url)
        values = {}
        for line in lines:
            if not line.startswith(('pset4_batch_decision_psi{', 'pset4_batch_psi_alert_threshold{')):
                continue
            labels = dict(re.findall(r'(\w+)="([^"]*)"', line))
            if labels.get('feature') == FEATURE and labels.get('batch') == '5':
                key = (labels['simulation'], labels['scenario'])
                metric = line.split('{')[0].removeprefix('pset4_batch_')
                values.setdefault(key, {})[metric] = float(line.split()[-1])
        require(len({key[0] for key in values}) == 1, 'Se necesita una simulacion con metricas de edad del lote 5')
        simulation = next(iter(values))[0]
        rows = {}
        for scenario in ('clean', 'drift'):
            metrics = values[simulation, scenario]
            limit = metrics['psi_alert_threshold']
            score = metrics['decision_psi']
            print(f'{scenario}: umbral alto = {limit:.4f}')
            rows[scenario] = (score, score > limit)
        print('Se muestra el cruce de umbral, no la entrega de una notificacion.')
    else:
        proof = json.loads((ROOT / 'docs/evidencia/psi_live.json').read_text())
        simulation = proof['simulation_id']
        source = default_execution.read_text().strip() if default_execution.is_file() else proof['kestra_batch5_execution']
        print('Evidencia del lote 5 · ejecucion Kestra:', source)
        rows = {row['scenario']: (row['decision_age_psi'], row['age_alerts'] > 0)
                for row in proof['summary'] if row['batch_id'] == 5}
    print(simulation, '·', FEATURE)
    for scenario in ('clean', 'drift'):
        score, alert = rows[scenario]
        print(f'{scenario:6}  PSI ajustado: {score:.4f}  |  {"ALERTA" if alert else "sin alerta"}')
    require(not rows['clean'][1] and rows['drift'][1], 'El contraste esperado no aparece en estos datos')
    print('Solo evaluamos edad. Otras variables tambien alertan en lotes limpios.')


def comparison(result):
    print(f"Champion v{result['champion']['version']} vs. challenger v{result['challenger']['version']}")
    print(f"Ahorro: {result['improvement']:.2f} · margen exigido: {result['required_margin']:.2f}")
    print('Elegible para promoción:', 'sí' if result['eligible'] else 'no', '·', result['reason'])


def retraining(live):
    kestra = os.getenv('KESTRA_URL', 'http://localhost:8090').rstrip('/')
    simulation = os.getenv('SIMULATION_ID', 'nov2019_2048ssd_20261202')
    reviews = Path(os.getenv('REVIEWS_DIR', Path.home() / 'pset4-kestra/reviews'))
    default_execution = Path.home() / 'pset4-kestra/demo_execution_id'
    if ON_SERVER:
        print('Abrir Kestra en la laptop: ssh -NT -L 8090:127.0.0.1:8090 h200', flush=True)
        print('UI: http://localhost:8090/ui/ · usuario aguaman@pset4.local', flush=True)
        print('Contrasena: cat ~/pset4-kestra/ui_password', flush=True)
    paused = default_execution.read_text().strip() if default_execution.is_file() else '(lanzar Execute)'
    print(f'Paso manual en Kestra: {kestra}', flush=True)
    print('Flows -> ssd_failure_prediction.pset4 -> revision_reentrenamiento', flush=True)
    print(f'Ejecucion en pausa (dictamen): {paused}', flush=True)
    print('Mostrar comparar_v5_v7 -> mostrar_comparacion (Outputs) -> dictamen (PAUSED).', flush=True)
    print('La comparacion recalcula el criterio economico del entrenamiento H200 del 7/12.', flush=True)
    print('No lanza un ajuste nuevo ni cambia el champion.', flush=True)
    print('Resume: approve=false si no es elegible, approver y reason.', flush=True)
    print('Mostrar registrar_dictamen. Este script no aprueba ni cambia MLflow.', flush=True)
    use_live = live or ON_SERVER
    if not use_live:
        print('\nEvidencia archivada · entrenamiento manual en H200:')
        comparison(json.loads((ROOT / 'docs/evidencia/reentrenamiento_h200_20261207.json').read_text())['comparacion'])
        return
    preset = default_execution.read_text().strip() if default_execution.is_file() else ''
    prompt = f'ID de ejecucion de Kestra [{preset}]: ' if preset else 'ID de ejecucion de Kestra: '
    execution = input(prompt).strip() or preset
    require(re.fullmatch(r'[A-Za-z0-9_-]{1,65}', execution), 'ID de ejecucion invalido')
    require(re.fullmatch(r'[A-Za-z0-9_-]{1,80}', simulation), 'SIMULATION_ID invalido')
    directory = reviews / simulation / f'retraining-{execution}'
    require((directory / 'comparison.json').is_file(), 'No hay comparacion local para esta ejecucion')
    comparison(json.loads((directory / 'comparison.json').read_text()))
    review = directory / 'review.json'
    if not review.is_file():
        input('Enter despues de registrar el dictamen en Kestra: ')
    require(review.is_file(), 'Todavia no hay dictamen registrado')
    print('Dictamen:', json.loads(review.read_text())['status'])
    print('GET /modelo', request(API + '/modelo'))


@contextmanager
def instance(alias, forced=False):
    import uvicorn
    os.environ.update(MODEL_URI=f'models:/{MODEL}@{alias}', FORCE_FALLBACK=str(forced).lower())
    server = uvicorn.Server(uvicorn.Config('api.main:create_app', factory=True, log_level='warning'))
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        thread = threading.Thread(target=server.run, kwargs={'sockets': [listener]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 120
            while not server.started:
                require(thread.is_alive() and time.monotonic() < deadline, 'No arrancó la API temporal')
                time.sleep(.2)
            yield f'http://127.0.0.1:{listener.getsockname()[1]}'
        finally:
            server.should_exit = True
            thread.join(timeout=15)
            require(not thread.is_alive(), 'La API temporal no se detuvo')


def verify(base, version, alias='champion'):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        model = request(base + '/modelo')
        if not model['fallback'] and model['alias'] == alias and model['version'] == version:
            print('GET /modelo', model)
            require(predict(base)['version_modelo'] == version, 'La predicción cambió de versión')
            return
        time.sleep(1)
    raise RuntimeError(f'No se cargó la versión {version}')


def rollback():
    from registry.client import Client
    from registry.transitions import Transitions
    client = Client(os.environ['MLFLOW_REGISTRY_URI'])
    manager = Transitions(client, Path(os.getenv('REGISTRY_STATE_DIR', '/tmp/pset4-registry-demo')), {})
    before = client.alias(MODEL, 'champion')['version']
    require(before == '5', f'Se esperaba champion v5 al inicio, hay v{before}')
    print('API:', API)
    print('Champion actual: v5. Demostración 5 → 6 → 5.')
    try:
        verify(API, '5')
        print('Cambio del champion a v6')
        manager._change(MODEL, 'champion', '6', '5', 'rollback_demonstration')
        verify(API, '6')
        print('Rollback del champion a v5')
        manager.rollback(MODEL, 'champion', '6')
        verify(API, '5')
    finally:
        current = client.alias(MODEL, 'champion')
        if current is None or str(current['version']) != '5':
            client.set_alias(MODEL, 'champion', '5')
            print('Restaurado champion a v5')
    require(client.alias(MODEL, 'champion')['version'] == '5', 'El champion no quedó en v5')


def switch():
    with instance('champion', True) as base:
        health = request(base + '/salud')
        require(health['fallback_forzado'] and health['fallback_activo'], 'Respaldo no disponible')
        print('FORCE_FALLBACK=true ·', health['fallback_activo'])
        if health['fallback_activo'] != 'regla_R_198':
            print('Respaldo de la imagen, NO es la regla R_198.')
        require(predict(base, True)['nombre_fallback'] == health['fallback_activo'], 'Respaldo incorrecto')
    print('FORCE_FALLBACK=false · regreso al champion')
    with instance('champion') as base:
        model = request(base + '/modelo')
        require(not model['fallback'] and model['alias'] == 'champion', 'No se recuperó el champion')
        verify(base, model['version'])


def isolated(scene):
    if scene == '4':
        print('Cambia el champion real 5 → 6 → 5 y lo verifica en', API, flush=True)
    else:
        print('Instancia temporal de la API (no reinicia pset4-api).', flush=True)
    command = '''set -eu
cd ~/Ciencia-De-Datos/src/main/psets/pset_4
image=$(docker inspect -f '{{.Image}}' pset4-api)
set --
if test -f src/res/operational/fallback/regla_R_198/fallback.json; then
  set -- -v "$PWD/src/res/operational/fallback/regla_R_198:/rule:ro" -e FALLBACK_EXPORTED_DIR=/rule
fi
exec docker run --rm -i --network host --user "$(id -u):$(id -g)" \
  -v "$PWD/src/main/python/registry:/app/registry:ro" -v "$PWD/src/main/python/retraining:/app/retraining:ro" \
  -v "$PWD/tests/fixtures:/app/tests/fixtures:ro" -e HOME=/tmp -e MODEL_REFRESH_SECONDS=2 \
  -e API_BASE_URL="${API_BASE_URL:-http://172.28.230.10:8000}" \
  -e MLFLOW_TRACKING_URI=http://127.0.0.1:5050 -e MLFLOW_REGISTRY_URI=http://127.0.0.1:5050 \
  -e FALLBACK_MODEL_DIR=/app/fallback "$@" "$image" python -u - '''
    runner = ['bash', '-c'] if ON_SERVER else ['ssh', '-T', os.getenv('H200_SSH', 'h200')]
    subprocess.run([*runner, command + scene], input=SCRIPT.read_bytes(), check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, epilog=' · '.join(f'{key}: {title}' for key, title in SCENES.items()))
    parser.add_argument('escena', choices=[*SCENES, 'todas'])
    parser.add_argument('--vivo', action='store_true', help='5: leer el exportador; 6: leer los resultados locales de Kestra por ID')
    args = parser.parse_args()
    for scene in SCENES if args.escena == 'todas' else [args.escena]:
        if args.escena == 'todas' and input(f'Enter para escena {scene}, s para saltar: ').strip():
            continue
        print(f'\n{scene} · {SCENES[scene]}\n', flush=True)
        if scene == '3':
            validation()
        elif scene == '5':
            drift(args.vivo)
        elif scene == '6':
            retraining(args.vivo)
        else:
            isolated(scene)


if __name__ == '__main__':
    try:
        if sys.argv[0] == '-':
            logging.disable(logging.INFO)
            warnings.filterwarnings('ignore', message=r'.*WARNING: /workspace/src/', category=UserWarning)
            {'4': rollback, '7': switch}[sys.argv[1]]()
        else:
            main()
    except (RuntimeError, OSError, KeyError, ValueError, subprocess.CalledProcessError, EOFError) as error:
        sys.exit(f'Demo interrumpida: {error}')
    except KeyboardInterrupt:
        sys.exit(130)
