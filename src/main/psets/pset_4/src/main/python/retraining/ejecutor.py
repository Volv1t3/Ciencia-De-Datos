"""Transporte de una solicitud inmutable a un entrenador local o a un H200."""
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory

from operational.filesystem import sync_directory
from simulacion.storage import Store


SSH_FIELDS = ('HOST', 'USER', 'PROJECT_DIR', 'CONTAINER', 'GPU_ID')
RETRY = 75
RESULT_FILES = {'request.json', 'state.json', 'comparison.json', 'champion.json', 'challenger.json', 'run.json'}


def ssh_binding():
    return hashlib.sha256(json.dumps([os.getenv(f'PSET4_H200_{key}') for key in SSH_FIELDS]).encode()).hexdigest()


def ssh_command(plan):
    if plan['executor_binding'] != ssh_binding():
        raise ValueError('El intento quedó fijado a otro destino SSH; restaurar su configuración')
    host, user, project, container, gpu = (os.environ[f'PSET4_H200_{key}'] for key in SSH_FIELDS)
    values = ((host, r'[A-Za-z0-9][A-Za-z0-9.-]*'), (user, r'[A-Za-z_][A-Za-z0-9_.-]*'),
              (container, r'[A-Za-z0-9][A-Za-z0-9_.-]*'), (gpu, r'[0-9]+|GPU-[a-fA-F0-9-]+'),
              (plan['git_commit'], r'[0-9a-f]{40}'))
    if any(not re.fullmatch(pattern, value) for value, pattern in values) or not project.startswith('/'):
        raise ValueError('Configurar host, usuario, directorio absoluto, contenedor, GPU y SHA fijo del H200')
    job = hashlib.sha256(f"{plan['simulation_id']}:{plan['attempt']}".encode()).hexdigest()[:24]
    script = str(PurePosixPath(project) / 'src/main/python/retraining/remote_job.sh')
    command = shlex.join(['bash', script, project, container, gpu, plan['git_commit'], job])
    key = Path(os.environ['PSET4_SSH_KEY'])
    known_hosts = Path(os.environ['PSET4_SSH_KNOWN_HOSTS'])
    if not key.is_file() or not known_hosts.is_file():
        raise ValueError('Montar la llave SSH y known_hosts de confianza en solo lectura')
    return ['ssh', '-F', '/dev/null', '-T', '-o', 'BatchMode=yes', '-o', 'IdentitiesOnly=yes',
            '-o', 'StrictHostKeyChecking=yes', '-o', f'UserKnownHostsFile={known_hosts}',
            '-o', 'GlobalKnownHostsFile=/dev/null', '-o', 'ConnectTimeout=15',
            '-o', 'ServerAliveInterval=30', '-o', 'ServerAliveCountMax=3',
            '-i', str(key), '--', f'{user}@{host}', command]


def extract_results(archive, destination, plan):
    with tarfile.open(archive) as bundle:
        members = bundle.getmembers()
        paths = [PurePosixPath(member.name) for member in members]
        if len(set(paths)) != len(paths):
            raise ValueError('El H200 devolvió archivos duplicados')
        for path, member in zip(paths, members):
            allowed = (str(path) in RESULT_FILES or
                       (plan['export_rule'] and path.parts and path.parts[0] == 'fallback'))
            if (not allowed or path.is_absolute() or '..' in path.parts or
                    not (member.isfile() or member.isdir())):
                raise ValueError('Ruta o tipo de archivo inesperado en la respuesta del H200')
        bundle.extractall(destination, filter='data')
    result = Store(destination.parent, destination.name)
    if result.read('request.json') != plan or result.read('state.json') != {'status': 'done'}:
        raise ValueError('La respuesta del H200 no corresponde al intento terminado')
    if any(not (destination / name).is_file() for name in RESULT_FILES):
        raise ValueError('El H200 devolvió un resultado incompleto')


def execute_request(plan, output):
    mode = plan['executor']
    output.write('request.json', plan)
    request = output.directory / 'request.json'
    target = output.directory / 'result'
    if mode == 'local':
        result = subprocess.run([sys.executable, '-m', 'retraining.reentrenar', 'train',
                                 '--request', str(request), '--result', str(target)], check=False)
        return result.returncode, Store(target.parent, target.name)
    if mode != 'ssh':
        raise ValueError('RETRAINING_EXECUTOR debe ser ssh o local')
    if target.is_dir():
        existing = Store(target.parent, target.name)
        if existing.read('request.json') != plan or existing.read('state.json') != {'status': 'done'}:
            raise ValueError('El intento local ya tiene un resultado incompatible')
        return 0, existing
    with TemporaryDirectory(dir=output.directory) as temp:
        archive = Path(temp) / 'response.tar'
        with request.open('rb') as payload, archive.open('wb') as response:
            state = subprocess.run(ssh_command(plan), stdin=payload, stdout=response, check=False).returncode
        if state:
            return (RETRY if state in (255, RETRY) else state), None
        staged = Path(temp) / 'result'
        staged.mkdir()
        try:
            extract_results(archive, staged, plan)
        except (tarfile.TarError, EOFError, json.JSONDecodeError):
            return RETRY, None
        os.rename(staged, target)
        sync_directory(target.parent, 'kestra')
    return 0, Store(target.parent, target.name)
