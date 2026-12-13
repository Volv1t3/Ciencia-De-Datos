import os
import sys
import tarfile

import pytest

from retraining.ejecutor import RESULT_FILES, execute_request, extract_results, ssh_binding
from retraining.events import TrainingJournal
from simulacion.storage import Store


def test_ssh_returns_same_attempt_after_link_drops(tmp_path, monkeypatch):
    key, hosts = tmp_path / 'key', tmp_path / 'known_hosts'
    key.touch()
    hosts.touch()
    fake_job = tmp_path / 'fake-remote-attempt'
    for name, value in {
        'PSET4_H200_HOST': 'h200.invalid', 'PSET4_H200_USER': 'prueba',
        'PSET4_H200_PROJECT_DIR': "/proyecto con espacios y 'comillas'",
        'PSET4_H200_CONTAINER': 'pset4-test', 'PSET4_H200_GPU_ID': '7',
        'PSET4_SSH_KEY': str(key), 'PSET4_SSH_KNOWN_HOSTS': str(hosts),
        'FAKE_REMOTE_JOB': str(fake_job), 'PATH': f'{tmp_path}:{os.environ["PATH"]}',
    }.items():
        monkeypatch.setenv(name, value)
    ssh = tmp_path / 'ssh'
    ssh.write_text(f'#!{sys.executable}\n' + """
import io
import json
import os
from pathlib import Path
import shlex
import sys
import tarfile

assert 'BatchMode=yes' in sys.argv and 'StrictHostKeyChecking=yes' in sys.argv
assert 'prueba@h200.invalid' in sys.argv
argv = shlex.split(sys.argv[-1])
assert argv[2] == "/proyecto con espacios y 'comillas'"
assert argv[3:6] == ['pset4-test', '7', 'b' * 40]
payload = sys.stdin.buffer.read()
job = Path(os.environ['FAKE_REMOTE_JOB'])
try:
    with job.open('xb') as stream:
        stream.write(payload)
except FileExistsError:
    assert job.read_bytes() == payload
else:
    sys.exit(255)  # El entrenador completó el intento y se cortó la respuesta.
with tarfile.open(fileobj=sys.stdout.buffer, mode='w|') as tar:
    for name in ('state', 'request', 'run', 'comparison', 'champion', 'challenger'):
        contents = payload if name == 'request' else json.dumps({'status':'done'}).encode()
        info = tarfile.TarInfo(name + '.json')
        info.size = len(contents)
        tar.addfile(info, io.BytesIO(contents))
""")
    ssh.chmod(0o755)
    plan = {'simulation_id': 's', 'attempt': 'intento', 'git_commit': 'b' * 40,
            'executor': 'ssh', 'executor_binding': ssh_binding(), 'export_rule': False}
    output = Store(tmp_path, 'coordinator')
    assert execute_request(plan, output) == (75, None)
    code, artifact = execute_request(plan, output)
    assert code == 0 and artifact.read('request.json') == plan
    assert set(path.name for path in artifact.directory.iterdir()) == RESULT_FILES
    fake_job.unlink()
    assert execute_request(plan, output)[0] == 0
    assert not fake_job.exists()


def test_transport_rejects_tar_link(tmp_path):
    archive = tmp_path / 'archive.tar'
    with tarfile.open(archive, 'w') as bundle:
        info = tarfile.TarInfo('fallback/unsafe')
        info.type, info.linkname = tarfile.SYMTYPE, '../../outside'
        bundle.addfile(info)
    with pytest.raises(ValueError, match='Ruta'):
        extract_results(archive, tmp_path / 'result', {'export_rule': True})


def test_training_journal_recovers_only_reattachable_attempts(tmp_path):
    store = Store(tmp_path, 'retry')
    store.write('manifest.json', {'simulation_id': 'retry'})
    side_effect = tmp_path / 'once'
    code = (
        'from pathlib import Path; import sys; p = Path(sys.argv[1]); '
        'found = p.exists(); p.touch(); sys.exit(0 if found else 75)'
    )
    command = [sys.executable, '-c', code, str(side_effect)]
    journal = TrainingJournal(store)
    assert journal.run('one', command, reattach=True) == 75
    assert journal.run('one', command, reattach=True) == 0
    assert journal.run('one', command, reattach=True) == 0
    with journal.transaction() as db:
        assert [r[0] for r in db.execute('SELECT kind FROM training_events ORDER BY occurred_at')] == [
            'training.started', 'training.completed']
