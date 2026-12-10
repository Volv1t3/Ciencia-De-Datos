"""Decidir, entrenar y registrar un dictamen humano sin mezclar esas operaciones."""
import argparse
import ast
from contextlib import contextmanager
from datetime import date, datetime, timezone
import fcntl
import json
import math
import os
from pathlib import Path
import re
import sys

from operational.json import canonical_json
from registry.client import SDKClient
from registry.transitions import Transitions
from retraining.datos import META, TRAINING_START, SnapshotCache, build_cache, holdout_inputs, labeled
from retraining.evaluacion import cv_budget, evaluate_scores, training_module
from retraining.evidence import Evaluation
from retraining.politica import load_policy, select_holdout, trigger
from retraining.promocion import decide
from simulacion.drift import DRIFT_BATCH, DRIFT_FEATURE, DRIFT_OFFSET_DAYS, SCENARIOS
from simulacion.storage import Store


DRIFT = {'batch_id': DRIFT_BATCH, 'feature': DRIFT_FEATURE, 'add_days': DRIFT_OFFSET_DAYS}


REGISTRY_CONFIG = Path(os.getenv('REGISTRY_CONFIG_DIR') or Path(__file__).resolve().parents[3] / 'res/config/registry')


def registry(*, coordinator=True):
    import mlflow

    mlflow.set_tracking_uri(os.environ['MLFLOW_TRACKING_URI'])
    mlflow.set_registry_uri(os.getenv('MLFLOW_REGISTRY_URI', mlflow.get_tracking_uri()))
    client = mlflow.MlflowClient()
    bindings = json.loads((REGISTRY_CONFIG / 'reference.json').read_text())
    if not coordinator:
        return mlflow, client, bindings
    transitions = Transitions(SDKClient(client), os.getenv('REGISTRY_STATE_DIR', '/workspace/registry'), bindings)
    return mlflow, client, transitions


@contextmanager
def locked(store):
    with (store.directory / '.attempt.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def attempt_store(store, attempt):
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,65}', attempt):
        raise ValueError('Identificador de intento inválido')
    return Store(store.directory, f'retraining-{attempt}')


def attempts(store):
    return [Store(store.directory, path.name) for path in sorted(store.directory.glob('retraining-*'))
            if path.is_dir()]


def plan_attempt(store, attempt, scenario, as_of=None, holdout=None, policy=None):
    policy = policy or load_policy()
    if scenario not in SCENARIOS:
        raise ValueError('Escenario desconocido')
    output = attempt_store(store, attempt)
    with locked(output):
        request = {'scenario': scenario, 'requested_as_of': as_of, 'requested_holdout': holdout}
        old = output.read('decision.json')
        if old:
            if old['request'] != request:
                raise ValueError('Intento ya reservado para otros parámetros')
            return old
        manifest = store.read('manifest.json')
        if not manifest:
            result = {'train': False, 'motivo': 'sin_manifesto', 'batches': [],
                      'scenario': scenario, 'simulation_id': store.directory.name}
        else:
            clock = date.fromisoformat(as_of or manifest['clock'])
            if clock > date.fromisoformat(manifest['clock']):
                raise ValueError('Avanzar el reloj de la simulación y materializar sus labels primero')
            completed = [previous.read('comparison.json') for previous in attempts(store)]
            last_batch = max((item['trigger_batch'] for item in completed if item
                              and date.fromisoformat(item['as_of']) <= clock), default=0)
            reports = {b['batch_id']: store.read(f"monitoring_{scenario}_{b['batch_id']}.json", {})
                       for b in manifest['batches']}
            records = store.read('evaluations.json', [])
            result = trigger(manifest['batches'], records, reports, scenario, clock, policy, last_batch)
            if result['train']:
                batch, training_end = select_holdout(manifest['batches'], records, scenario, clock, policy, holdout)
                contract = manifest['config']['contract']
                from retraining.ejecutor import ssh_binding

                mode = os.getenv('RETRAINING_EXECUTOR', 'local')
                if mode not in {'ssh', 'local'}:
                    raise ValueError('RETRAINING_EXECUTOR debe ser ssh o local')
                result.update(executor=mode, executor_binding=ssh_binding() if mode == 'ssh' else None,
                              batch=batch, training_end=training_end.isoformat(), contract=contract,
                              simulation_id=manifest['simulation_id'], source=manifest['config']['source'],
                              trigger_batch=result['batches'][-1], attempt=attempt, drift=DRIFT,
                              git_commit=os.getenv('TRAINING_GIT_COMMIT') or training_module('pipeline').commit_git(),
                              export_rule=os.getenv('RETRAINING_EXPORT_RULE', 'false') == 'true')
        result['request'] = request
        output.write('decision.json', result)
        return result


def typed_param(raw, fitted):
    if isinstance(fitted, str):
        return raw
    try:
        return ast.literal_eval(raw)
    except (ValueError, SyntaxError) as error:
        raise ValueError(f'Hiperparámetro inválido del champion: {raw!r}') from error


def champion_settings(run, champion, device):
    pl = training_module('pipeline')
    if not re.fullmatch(r'cpu|cuda(?::[0-9]+)?', device):
        raise ValueError('RETRAINING_DEVICE debe ser cpu, cuda o cuda:N')
    params = run.data.params
    family = run.data.tags['familia']
    seed, fraction = int(params['semilla']), float(params['frac_sanos_train'])
    if not 0 < fraction <= 1:
        raise ValueError('Fracción de SSD sanos fuera de rango')
    fitted = champion.named_steps['modelo'].get_params(deep=False)
    hp = {}
    for key, value in params.items():
        if key.startswith('hp_'):
            name = key.removeprefix('hp_')
            hp[name] = typed_param(value, fitted[name])
            if name != 'device' and hp[name] != fitted[name]:
                raise ValueError(f'Hiperparámetro {name} del run no coincide con el modelo registrado')
    if 'device' in fitted:
        hp['device'] = device
        champion.named_steps['modelo'].get_booster().set_param({'device': device})
    challenger = pl.construir_modelo(family, hp, seed)
    effective, reference = pl._params_planos(challenger), pl._params_planos(champion)
    effective.pop('device', None)
    reference.pop('device', None)
    if effective != reference:
        raise ValueError('Los parámetros efectivos del challenger difieren del champion')
    return challenger, family, seed, fraction, hp


def same_table(snapshot, simulation):
    """Misma OBT aunque cambie la base: el share de Snowflake conserva esquema y tabla."""
    return snapshot.upper().split('.')[-2:] == simulation.upper().split('.')[-2:]


def train_request(plan, output, cache, client, mlflow, bindings, csv_path):
    from retraining.politica import Policy

    policy = Policy(**plan['policy'])
    attempt = plan['attempt']
    if not plan['train'] or plan['drift'] != DRIFT or plan['scenario'] not in SCENARIOS:
        raise ValueError('Solicitud de entrenamiento incompatible')
    if plan['git_commit'] != (os.getenv('TRAINING_GIT_COMMIT') or training_module('pipeline').commit_git()):
        raise ValueError('La revisión del entrenador difiere de la solicitada')
    if plan['git_commit'] == 'desconocido':
        raise ValueError('Configurar TRAINING_GIT_COMMIT al construir el worker')
    if (date.fromisoformat(plan['as_of']) < date.fromisoformat(plan['batch']['available_on']) or
            (date.fromisoformat(plan['batch']['start']) - date.fromisoformat(plan['training_end'])).days
            != policy.embargo_days + 1):
        raise ValueError('Solicitud con un holdout inmaduro o embargo incorrecto')
    contract, batch = plan['contract'], plan['batch']
    name = contract['nombre']
    current = SDKClient(client).alias(name, 'champion')
    if current is None or (current['version'], current['run_id']) != (contract['version'], contract['run_id']):
        raise ValueError('El champion cambió; iniciar una simulación con el contrato actual')
    run = client.get_run(current['run_id'])
    training_end = date.fromisoformat(plan['training_end'])
    holdout_start, holdout_end = (date.fromisoformat(batch[field]) for field in ('start', 'end'))
    champion_end = date.fromisoformat(run.data.params['entrenamiento'].split()[-1])
    horizon = plan['policy']['embargo_days']
    if (holdout_start - champion_end).days <= horizon:
        raise ValueError('El holdout solapa el entrenamiento o el embargo del champion')
    if training_end < TRAINING_START:
        raise ValueError('Ventana de entrenamiento vacía')
    if not same_table(cache.manifest['tabla_origen'], plan['source']):
        raise ValueError('El snapshot y la simulación apuntan a OBT distintas')
    cv_model, cv_run = run.data.params['origen'], run.data.tags['corrida_cv']
    if bindings['cv_runs'].get(cv_model) != cv_run:
        raise ValueError('Linaje de CV del champion no reconocido')
    k = plan['policy']['k']
    budget = cv_budget(csv_path, cv_model, k)
    registered_budget = run.data.metrics['presupuesto_alertas_por_1000']
    if not math.isclose(budget, registered_budget, rel_tol=1e-9):
        raise ValueError('El presupuesto para k no coincide con el registrado')
    columns = contract['columns']
    dataset = cache.manifest['dataset_sha256']
    # El hash es la identidad de los datos; el nombre de la base no basta ni sobra.
    if dataset != contract.get('dataset_sha256'):
        raise ValueError('El snapshot no coincide con el de la simulación')
    if (date.fromisoformat(cache.manifest['fecha_inicio']) > TRAINING_START
            or date.fromisoformat(cache.manifest['fecha_corte']) < holdout_end):
        raise ValueError('El snapshot no cubre el histórico y el holdout completos')
    pl = training_module('pipeline')
    pl.verificar_sin_fuga(columns)
    if len(columns) != len(set(columns)):
        raise ValueError('La firma contiene features duplicadas')
    holdout = labeled(cache.read(holdout_start, holdout_end))
    features = holdout_inputs(holdout, columns, plan['scenario'], batch['batch_id'])
    model_uri = f"models:/{name}/{current['version']}"
    champion = mlflow.sklearn.load_model(model_uri)
    signature = mlflow.models.get_model_info(model_uri).signature
    if (signature is None or signature.inputs.input_names() != columns
            or list(champion.feature_names_in_) != columns):
        raise ValueError('La firma del champion difiere del contrato de simulación')
    model, family, seed, fraction, hp = champion_settings(run, champion, os.getenv('RETRAINING_DEVICE', 'cpu'))
    train = labeled(cache.read(TRAINING_START, training_end), require_both=True)
    # Igual que 05_seleccion: se conservan todas las historias con un positivo.
    if not set(columns).issubset(train.columns):
        raise ValueError('La caché R carece de features necesarias para el champion')
    positions = pl.muestra_por_disco(train[META], fraction, seed)
    x_train = train.iloc[positions, train.columns.get_indexer(columns)]
    model.fit(x_train, train.TARGET_30D.to_numpy()[positions])
    example = x_train.head(5).copy()
    del x_train, train
    common = {'model_name': name, 'cv_model': cv_model, 'dataset_sha256': dataset,
              'window_start': batch['start'], 'window_end': batch['end'], 'as_of': plan['as_of']}
    base = holdout.loc[:, META]
    champion_scores = pl._score(champion, features)
    champion_eval = evaluate_scores(base.assign(score=champion_scores), {
        **common, 'version': current['version'], 'run_id': current['run_id'],
        'training_end': champion_end.isoformat()}, k, csv_path)
    challenger_scores = pl._score(model, features)
    # La evaluación calcula tau con SSD, fecha y score, antes de usar las etiquetas.
    threshold = pl.umbral_para_presupuesto(holdout.SSD_KEY, holdout.OBSERVATION_DATE,
                                          challenger_scores, budget)
    if not math.isfinite(threshold) and challenger_scores.max() < 1:
        threshold = 1.0
    mlflow.set_experiment(os.getenv('MLFLOW_EXPERIMENTO', pl.NOMBRE_EXPERIMENTO))
    run_id = pl.registrar_corrida(
        nombre=f"reentrenamiento_{plan['simulation_id']}_{attempt}", fase='reentrenamiento',
        familia=family, modelo=model, seed=seed, X_ejemplo=example, firma=signature,
        datos={'datos_sha256': dataset, 'tabla_origen': cache.manifest['tabla_origen']},
        metricas={'tau_operacion': threshold, 'presupuesto_alertas_por_1000': budget},
        params_extra={'origen': cv_model, 'entrenamiento': f'{TRAINING_START} a {training_end}',
                      'prueba': f'{holdout_start} a {holdout_end}', 'frac_sanos_train': fraction,
                      **{f'hp_{key}': value for key, value in hp.items()}},
        tags_extra={'corrida_cv': cv_run, 'motivo': plan['motivo'], 'simulation_id': plan['simulation_id'],
                    'scenario': plan['scenario'], 'trigger_batch': str(plan['trigger_batch']),
                    'champion_version': current['version'], 'champion_run_id': current['run_id'],
                    'training_attempt': attempt})
    output.write('run.json', {'run_id': run_id})
    version = mlflow.register_model(f'runs:/{run_id}/pipeline', name)
    challenger_eval = evaluate_scores(base.assign(score=challenger_scores), {
        **common, 'version': str(version.version), 'run_id': run_id, 'training_end': training_end.isoformat()},
        k, csv_path)
    comparison = decide(champion_eval, challenger_eval, csv_path)
    if challenger_eval.operating_threshold is None:
        comparison.update(eligible=False, reason='sin_umbral_representable_para_servicio')
    actual_tau = float(run.data.metrics['tau_operacion'])
    actual = pl.metricas_evento(holdout.SSD_KEY, holdout.OBSERVATION_DATE,
                                holdout.DAYS_TO_FAILURE, champion_scores, actual_tau)
    comparison.update(
        champion_serving={'threshold': actual_tau, **actual,
                          'cost_per_1000_ssd_months': float(pl.costo_por_1000(
                              actual['alertas'], actual['aciertos'], actual['eventos'],
                              champion_eval.exposure_ssd_months, k))},
        attempt=attempt, scenario=plan['scenario'], as_of=plan['as_of'], holdout_batch=batch['batch_id'],
        trigger_batch=plan['trigger_batch'], trigger_reason=plan['motivo'],
        simulation_id=plan['simulation_id'])
    output.write('champion.json', champion_eval.to_dict())
    output.write('challenger.json', challenger_eval.to_dict())
    if plan['export_rule']:
        from retraining.respaldo import export_rule

        export_rule(cache, signature.inputs.to_dict(), csv_path, k, output.directory / 'fallback')
    output.write('comparison.json', comparison)
    return comparison



def run_trainer(request_path, result_path):
    """Único comando de entrenamiento, sin acceso a las simulaciones del coordinador."""
    plan = json.loads(request_path.read_text())
    output = Store(result_path.parent, result_path.name)
    csv_path = REGISTRY_CONFIG / 'costo_por_pliegue.csv'
    with locked(output):
        old = output.read('request.json')
        if old and old != plan:
            raise ValueError('Identificador de job reutilizado para otra solicitud')
        state = output.read('state.json', {}).get('status')
        if state == 'done':
            return
        if state == 'running':
            output.write('state.json', {'status': 'failed', 'error': 'entrenamiento_interrumpido'})
        if state in {'running', 'failed'}:
            raise ValueError('El intento anterior requiere revisión antes de iniciar uno nuevo')
        output.write('request.json', plan)
        output.write('state.json', {'status': 'running'})
        try:
            mlflow, client, bindings = registry(coordinator=False)
            train_request(plan, output, SnapshotCache.from_env(), client, mlflow, bindings, csv_path)
        except Exception as error:
            output.write('state.json', {'status': 'failed', 'error': type(error).__name__})
            raise
        output.write('state.json', {'status': 'done'})


def collect_attempt(attempt, output):
    from retraining.ejecutor import execute_request

    with locked(output):
        comparison = output.read('comparison.json')
        if comparison:
            return 0
        plan = output.read('decision.json')
        code, result = execute_request(plan, output)
        if code:
            return code
        comparison = result.read('comparison.json')
        champion = Evaluation.from_dict(result.read('champion.json'))
        challenger = Evaluation.from_dict(result.read('challenger.json'))
        if (comparison['attempt'] != attempt or comparison['simulation_id'] != plan['simulation_id']
                or (champion.version, champion.run_id) != (plan['contract']['version'], plan['contract']['run_id'])
                or challenger.run_id != result.read('run.json')['run_id']
                or comparison['champion'] != champion.to_dict() or comparison['challenger'] != challenger.to_dict()):
            raise ValueError('Resultado de entrenamiento incompatible con la solicitud')
        _, _, transitions = registry()
        name = challenger.model_name
        current = transitions.client.alias(name, 'challenger')
        transitions.stage_challenger(name, challenger.version, challenger.run_id,
                                     current['version'] if current else None, f"{plan['simulation_id']}:{attempt}")
        for filename in ('run.json', 'champion.json', 'challenger.json'):
            output.write(filename, result.read(filename))
        output.write('comparison.json', comparison)
        return 0

def record_review(store, attempt, approve, approver, reason, transitions, csv_path):
    output = attempt_store(store, attempt)
    with locked(output):
        comparison = output.read('comparison.json')
        if not comparison:
            raise ValueError('No existe una comparación para revisar')
        if approve is not None and (type(approve) is not bool or not approver.strip() or not reason.strip()):
            raise ValueError('Registrar la aprobación o rechazo con responsable y motivo')
        request = {'approve': approve, 'approver': approver.strip(), 'reason': reason.strip()}
        previous = output.read('review.json')
        if previous:
            if previous['request'] != request:
                raise ValueError('El dictamen de este intento ya está registrado')
            if previous['status'] != 'pendiente':
                return previous
        review = previous or {'request': request, 'timestamp': datetime.now(timezone.utc).isoformat(),
                              'status': 'pendiente', 'attempt': attempt}
        if approve is None:
            review['status'] = 'plazo_vencido'
        elif not approve:
            review['status'] = 'rechazado'
        elif not comparison['eligible']:
            review['status'] = 'rechazado_por_regla'
        else:
            output.write('review.json', review)
            champion = Evaluation.from_dict(comparison['champion'])
            challenger = Evaluation.from_dict(comparison['challenger'])
            try:
                event = transitions.promote(champion, challenger, csv_path,
                                            operation_id=f"{comparison['simulation_id']}:{attempt}")
            except ValueError as error:
                if str(error) != 'Alias changed since evaluation; refusing stale transition':
                    raise
                review['status'] = 'rechazado_por_champion_distinto'
            else:
                review.update(status='promovido', transition_id=event['id'])
        output.write('review.json', review)
        return review


def export_runs(directory, experiment):
    import mlflow

    directory = Path(directory)
    runs = mlflow.search_runs(experiment_names=[experiment], max_results=50_000)
    if runs.empty or 'tags.fase' not in runs:
        raise ValueError('No se encontraron corridas del experimento con fase')
    retraining = runs[runs['tags.fase'] == 'reentrenamiento']
    if retraining.empty:
        raise ValueError('No hay corridas reales de reentrenamiento para exportar')
    runs.to_csv(directory / 'corridas.csv', index=False)
    retraining.to_csv(directory / 'reentrenamientos.csv', index=False)


def emit(value):
    print(canonical_json(value))
    # Outputs estructurados para Kestra; los mismos datos quedan en el Store.
    if os.getenv('KESTRA_EXECUTION_ID'):
        print('::' + canonical_json({'outputs': value}) + '::')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['decision', 'execute', 'collect', 'train', 'review', 'cache', 'export'])
    parser.add_argument('--output-dir', default='docs')
    parser.add_argument('--request', type=Path)
    parser.add_argument('--result', type=Path)
    args = parser.parse_args()
    if args.command == 'train':
        if not args.request or not args.result:
            parser.error('train requiere --request y --result')
        run_trainer(args.request, args.result)
        return
    if args.command == 'cache':
        build_cache(os.environ['DATOS_DIR'])
        return
    if args.command == 'export':
        registry()
        export_runs(args.output_dir, os.getenv('MLFLOW_EXPERIMENTO', training_module('pipeline').NOMBRE_EXPERIMENTO))
        return
    store = Store(os.getenv('SIMULATIONS_DIR', '/workspace/simulations'), os.environ['SIMULATION_ID'])
    attempt = os.environ['RETRAINING_ATTEMPT']
    if args.command == 'decision':
        requested = os.getenv('RETRAINING_HOLDOUT', '')
        result = plan_attempt(store, attempt, os.getenv('RETRAINING_SCENARIO', 'drift'),
                              os.getenv('RETRAINING_AS_OF') or None, int(requested) if requested else None)
        emit({'train': result['train'], 'motivo': result['motivo'], 'batches': result['batches']})
        return
    output = attempt_store(store, attempt)
    csv_path = REGISTRY_CONFIG / 'costo_por_pliegue.csv'
    if args.command == 'execute':
        from retraining.run import main as run_training

        plan = output.read('decision.json')
        if not plan or not plan['train']:
            raise ValueError('No hay decisión afirmativa para ejecutar')
        code = run_training(['--attempt-id', attempt, '--scenario', plan['scenario'],
                             '--batch-id', str(plan['trigger_batch']), '--logical-at', plan['as_of'],
                             '--run-metadata', str(output.directory / 'run.json'),
                             '--reattach', '--', sys.executable, '-m', 'retraining.reentrenar', 'collect'])
        if code:
            raise SystemExit(code)
        emit(output.read('comparison.json'))
    elif args.command == 'collect':
        raise SystemExit(collect_attempt(attempt, output))
    else:
        human = os.getenv('RETRAINING_APPROVE', '')
        if human not in {'', 'true', 'false'}:
            raise ValueError('Aprobación inválida')
        _, _, transitions = registry()
        emit(record_review(store, attempt, None if not human else human == 'true',
                           os.getenv('RETRAINING_APPROVER', ''), os.getenv('RETRAINING_REASON', ''),
                           transitions, csv_path))


if __name__ == '__main__':
    main()
