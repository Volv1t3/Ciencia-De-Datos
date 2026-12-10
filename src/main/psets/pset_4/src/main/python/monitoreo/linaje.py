"""Vincula un modelo reentrenado con la CV histórica, conservando sus límites."""
from datetime import date


def monitored_lineage(client, contract, cv, bindings):
    legacy = {'cv': cv, 'window': ['2018-01-01', '2019-09-30'],
              'protocol_warning': 'Actual model fit includes July; not corrected training'}
    if cv['run_id'] == contract['run_id']:
        return legacy
    registered = client.version(contract['nombre'], contract['version'])
    if registered['run_id'] != contract['run_id']:
        raise ValueError('Monitoring contract does not match registered version')
    current = contract['run_id']
    visited = set()
    origin = cv_run = None
    window = None
    while True:
        if current in visited:
            raise ValueError('CV lineage contains a cycle')
        visited.add(current)
        run = client.run(current)['data']
        params, tags = ({item['key']: item['value'] for item in run[field]} for field in ('params', 'tags'))
        if origin is None:
            origin, cv_run = params.get('origen'), tags.get('corrida_cv')
            if not cv_run or bindings['cv_runs'].get(origin) != cv_run:
                raise ValueError('CV run does not match model lineage')
        if (params.get('origen'), tags.get('corrida_cv')) != (origin, cv_run):
            raise ValueError('CV lineage changed')
        if current == cv['run_id']:
            break
        if tags.get('fase') != 'reentrenamiento' or not tags.get('champion_run_id'):
            raise ValueError('CV run does not match model lineage')
        if window is None:
            start, end = params['entrenamiento'].split(' a ')
            if date.fromisoformat(start) > date.fromisoformat(end):
                raise ValueError('Invalid fitted window')
            window = [start, end]
        parent = client.version(contract['nombre'], tags['champion_version'])
        if parent['run_id'] != tags['champion_run_id']:
            raise ValueError('CV parent version/run mismatch')
        current = parent['run_id']
    return {'cv': {**cv, 'same_window': False, 'lineage': {'origen': origin, 'corrida_cv': cv_run},
                   'window': 'inherited_cv_descriptive_only'},
            'window': window, 'protocol_warning': 'CV histórica heredada; referencia descriptiva para este ajuste'}


def bound_calibration(artifact, reference):
    from monitoreo.calibration import validate_binding

    if ('lineage' in reference['cv'] and artifact['run_id'] == reference['cv']['run_id']):
        return None, 'uncalibrated_after_retraining'
    calibrated = validate_binding(artifact, reference)
    return calibrated, calibrated['status']
