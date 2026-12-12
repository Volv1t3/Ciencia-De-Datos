"""Verificación de solo lectura, ejecutada en H200 con el usuario SSH del equipo."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
from urllib.parse import urlencode
from urllib.request import urlopen


EXPECTED_SHA = 'c0b1ea5c055579e01023c006e04a040686c8a32a4f8512ceddb7070b0f2a111c'
EXPECTED_MODELS = {'champion': ('5', 'ee39486d8f394a31898a059488f704eb'),
                   'challenger': ('7', 'b4eccefc3fd8439cb1f98b3711446e64')}


def command(*args):
    return subprocess.check_output(args, text=True).strip()


def accessible(path):
    try:
        readable = path.is_file() and os.access(path, os.R_OK)
    except PermissionError:
        readable = False
    if not readable:
        raise SystemExit(f'El UID {os.getuid()} no puede leer {path}. Solicitar acceso al dueño del snapshot.')
    return path


def main():
    if os.getuid() == 0:
        raise SystemExit('Ejecutar como el usuario SSH, sin sudo')
    data = Path(os.environ['PSET4_H200_DATOS_DIR'])
    gpu = os.environ['PSET4_H200_GPU_ID']
    if not gpu:
        raise SystemExit('Indicar la GPU asignada por el equipo')
    manifest = json.loads(accessible(data / 'obt_mc1/manifiesto.json').read_text())
    cache = json.loads(accessible(data / 'cache_R/cache.json').read_text())
    if manifest['dataset_sha256'] != EXPECTED_SHA or cache['dataset_sha256'] != EXPECTED_SHA:
        raise SystemExit('El hash del snapshot o de la caché no coincide con el champion v5')
    for file in ('X.npy', 'meta.parquet', 'ssd_keys.parquet'):
        accessible(data / 'cache_R' / file)
    for filename, expected in manifest['archivos'].items():
        stored = accessible(data / 'obt_mc1' / filename)
        if os.getenv('PSET4_H200_REHASH_SNAPSHOT') == 'true':
            with stored.open('rb') as source:
                if hashlib.file_digest(source, 'sha256').hexdigest() != expected:
                    raise SystemExit(f'El contenido de {stored} difiere del manifiesto')
    print(f'Snapshot y caché legibles para UID:GID {os.getuid()}:{os.getgid()} · {EXPECTED_SHA}')
    if (int(os.environ['PSET4_H200_UID']), int(os.environ['PSET4_H200_GID'])) != (os.getuid(), os.getgid()):
        raise SystemExit('El contenedor debe usar UID:GID del usuario SSH')
    memory = command('nvidia-smi', '-i', gpu, '--query-gpu=memory.free', '--format=csv,noheader,nounits')
    if int(memory) < int(os.getenv('PSET4_H200_MIN_GPU_MIB', '81920')):
        raise SystemExit(f'GPU {gpu} con solo {memory} MiB libres; usar una GPU acordada con capacidad')
    print(f'GPU {gpu} · {memory} MiB libres')
    for directory in {Path.cwd(), data}:
        free = shutil.disk_usage(directory).free / 2**30
        print(f'{directory} · {free:.1f} GiB libres')
        if directory == Path.cwd() and free < int(os.getenv('PSET4_H200_MIN_DISK_GIB', '20')):
            raise SystemExit('Espacio insuficiente para los resultados del entrenador propio')
    parent = Path.cwd() / 'src/res/operational'
    while not parent.exists():
        parent = parent.parent
    if not os.access(parent, os.W_OK | os.X_OK):
        raise SystemExit(f'El usuario SSH no puede crear el almacenamiento propio en {parent}')
    container, image = os.environ['PSET4_H200_CONTAINER'], os.environ['PSET4_H200_IMAGE']
    if not container:
        raise SystemExit('Indicar un nombre exclusivo para el contenedor')
    print(f'Imagen disponible · {command("docker", "image", "inspect", "--format", "{{.Id}}", image)}')
    listed = command('docker', 'ps', '-a', '--format', '{{.Names}}')
    if container in listed.splitlines():
        owner = command('docker', 'inspect', '--format',
                        '{{index .Config.Labels "com.docker.compose.project"}}:{{index .Config.Labels "org.pset4.role"}}', container)
        if owner != 'pset4-h200-retraining:h200-retraining':
            raise SystemExit(f'El nombre {container} ya pertenece a otro servicio')
    print(f'Nombre propio disponible · {container}')
    registry = os.getenv('PSET4_H200_MLFLOW_URI', 'http://127.0.0.1:5050').rstrip('/')
    for alias, expected in EXPECTED_MODELS.items():
        query = urlencode({'name': os.getenv('MLFLOW_MODEL_NAME', 'ssd-failure-modelo'), 'alias': alias})
        with urlopen(f'{registry}/api/2.0/mlflow/registered-models/alias?{query}', timeout=10) as response:
            model = json.load(response)['model_version']
        if (str(model['version']), model['run_id']) != expected:
            raise SystemExit(f'El alias {alias} cambió. Revisar el punto de partida antes de continuar.')
        print(f'{alias}=v{model["version"]} · {model["run_id"]}')


if __name__ == '__main__':
    main()
