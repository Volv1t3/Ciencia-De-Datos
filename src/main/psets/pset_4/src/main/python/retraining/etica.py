"""Audita edad observada y recomienda acciones de retirada con soporte explícito."""
import argparse
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from operational.json import canonical_json
from registry.client import Client
from retraining.evaluacion import training_module
from retraining.negocio import business_table, live_records, live_rule
from retraining.politica import CONFIG, load_policy, metrics_by_batch
from simulacion.drift import SCENARIOS
from simulacion.storage import Store


def ethics_policy():
    config = yaml.safe_load((CONFIG / 'etica.yml').read_text())
    if config['version'] != 1:
        raise ValueError('Versión de política ética desconocida')
    return config


def age_groups(frame, config, k):
    if frame.duplicated(['SSD_KEY', 'OBSERVATION_DATE']).any():
        raise ValueError('La auditoría requiere SSD-días únicos')
    age = frame.AGE_ORIGINAL
    if (age.dropna() < 0).any():
        raise ValueError('Edad observada inválida')
    cuts = config['cortes_dias']
    if len(cuts) != 2 or not 0 < cuts[0] < cuts[1]:
        raise ValueError('Cortes de edad inválidos')
    labels = [f'≤ {cuts[0]} días', f'{cuts[0] + 1}–{cuts[1]} días', f'> {cuts[1]} días']
    groups = pd.cut(age, [-np.inf, *cuts, np.inf], labels=labels).cat.add_categories(['sin edad']).fillna('sin edad')
    pl = training_module('pipeline')
    result = []
    for group in [*labels, 'sin edad']:
        rows = frame.loc[groups == group]
        labeled = rows.loc[rows.TARGET_30D.isin([0, 1])]
        events = pl.eventos_anticipables(labeled.SSD_KEY, labeled.DAYS_TO_FAILURE) if len(labeled) else 0
        decision_rate = float((rows.PROBABILIDAD >= rows.UMBRAL).mean()) if len(rows) else None
        row = {'edad': group, 'filas': len(rows), 'ssd': int(rows.SSD_KEY.nunique()),
               'filas_etiquetadas': len(labeled), 'eventos': events, 'tasa_alerta': decision_rate,
               'tasa_operacion_normal': 1 - decision_rate if decision_rate is not None else None,
               'pr_auc_evento': None, 'precision_evento': None, 'recall_evento': None,
               'costo': None, 'estado': 'soporte_insuficiente'}
        if events >= config['min_eventos']:
            if not np.isfinite(labeled.PROBABILIDAD).all() or labeled.UMBRAL.nunique() != 1:
                raise ValueError('Se requiere score finito y un umbral servido por lote')
            threshold = float(labeled.UMBRAL.iloc[0])
            curve = pl.curva_evento(labeled.SSD_KEY, labeled.OBSERVATION_DATE,
                                   labeled.DAYS_TO_FAILURE, labeled.PROBABILIDAD)
            performance = pl.metricas_evento(labeled.SSD_KEY, labeled.OBSERVATION_DATE,
                                             labeled.DAYS_TO_FAILURE, labeled.PROBABILIDAD, threshold)
            exposure = pl.ssd_meses(labeled.SSD_KEY, labeled.OBSERVATION_DATE)
            row.update(pr_auc_evento=float(curve.pr_auc),
                       precision_evento=performance['precision_evento'] if performance['alertas'] else None,
                       recall_evento=performance['recall_evento'], estado='evaluado',
                       costo=float(pl.costo_por_1000(performance['alertas'], performance['aciertos'],
                                                    events, exposure, k)))
        result.append(row)
    return result


def withdrawal(records, criteria):
    """Cada criterio requiere racha consecutiva; un lote desconocido interrumpe la racha."""
    result = {}
    for name, policy in criteria.items():
        streak, history = [], []
        for record in sorted(records, key=lambda item: item['batch_id']):
            batch = record['batch_id']
            metric = record.get(policy['metric'])
            supported = (metric is not None and np.isfinite(metric)
                         and record.get('eventos', 0) >= policy.get('min_events', 0)
                         and record.get('filas', 0) >= policy.get('min_rows', 0))
            if name == 'costo_vs_regla_posreentrenamiento':
                supported = supported and record.get('champion_reentrenado') is True
            violates = None
            if supported:
                threshold = policy['threshold']
                violates = {'gt': metric > threshold, 'lt': metric < threshold}[policy['operator']]
            if violates is not True or (streak and batch != streak[-1] + 1):
                streak = []
            if violates:
                streak.append(batch)
            history.append({'batch_id': batch, 'value': float(metric) if supported else None,
                            'violates': violates})
        active = len(streak) >= policy['window_batches']
        result[name] = {**policy, 'recomienda_accion': active,
                        'batches': streak[-policy['window_batches']:], 'observaciones': history}
    return result


def fixture_audit(path, model_path, versioned_reference, config, k):
    import mlflow.sklearn

    frame = pd.read_parquet(path)
    pl = training_module('pipeline')
    model = mlflow.sklearn.load_model(str(model_path))
    scores = pl._score(model, frame.loc[:, list(model.feature_names_in_)])
    reference = json.loads(Path(versioned_reference).read_text())['models']['champion']['final_run']
    return {'alcance': 'Fixture enriquecido de 32 SSD; no estima tasas poblacionales', 'k': k,
            'referencia_edad': config,
            'rows': age_groups(frame.assign(AGE_ORIGINAL=frame.DAYS_SINCE_FIRST_SEEN, PROBABILIDAD=scores,
                                            UMBRAL=reference['metrics']['tau_operacion']), config, k)}


def live_audit(store, scenario, as_of, rule_bundle, config, k):
    from simulacion.repository import Repository

    manifest, clock, batches, records = live_records(store, as_of)
    outcomes, observations = [], []
    contract = manifest['config']['contract']
    if not batches:
        raise ValueError('No hay lotes maduros para auditar')
    rule, rule_state = live_rule(manifest, batches, scenario, clock, rule_bundle, k)
    business = business_table(batches, records, scenario, k, rule)
    repo = Repository(manifest['config']['source'])
    frame = repo.labeled_prefix(manifest, batches[-1], scenario, clock, audit_features=True)
    if frame.empty or len(frame) != sum(b['expected_rows'] for b in batches):
        raise ValueError('Join de auditoría incompleto')
    if set(frame.RUN_ID) != {contract['run_id']} or set(frame.VERSION_MODELO) != {contract['version']}:
        raise ValueError('Identidad de predicciones incompatible con la simulación')
    client = Client(os.getenv('MLFLOW_TRACKING_URI', 'http://127.0.0.1:5050'))
    tags = {item['key']: item['value'] for item in client.run(contract['run_id'])['data']['tags']}
    retrained = tags.get('fase') == 'reentrenamiento'
    metrics = metrics_by_batch(records, scenario)
    for row in business:
        bid = row['batch_id']
        current = frame[frame.BATCH_ID == bid]
        outcomes.append({'batch_id': bid, 'grupos': age_groups(current, config['edad'], k)})
        performance = metrics.get(bid, {})
        monitor = store.read(f'monitoring_{scenario}_{bid}.json', {})
        features = monitor.get('features', {}).get('DAYS_SINCE_FIRST_SEEN', {})
        observations.append({
            'batch_id': bid, 'eventos': performance.get('eventos', 0), 'filas': monitor.get('rows', 0),
            'champion_reentrenado': retrained, 'recall_evento': performance.get('recall_evento'),
            'fraccion_edad_faltante': features.get('missing_fraction'),
            'diferencia_costo_vs_regla': (row['modelo_acum'] - row['regla_acum']
                                         if row['modelo_acum'] is not None and row['regla_acum'] is not None else None),
        })
    return {'alcance': 'Simulación Snowflake', 'simulation_id': manifest['simulation_id'], 'scenario': scenario,
            'as_of': clock.isoformat(), 'regla_estado': rule_state, 'k': k, 'referencia_edad': config['edad'],
            'rows': outcomes, 'prefijo_acumulado': age_groups(frame, config['edad'], k),
            'retirada': withdrawal(observations, config['retirada'])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--simulation-id')
    source.add_argument('--fixture', type=Path)
    parser.add_argument('--model', type=Path, default=Path('tests/fixtures/champion'))
    parser.add_argument('--reference', type=Path, default=Path('docs/evidencia/promocion_pset3_mlflow.json'))
    parser.add_argument('--scenario', choices=SCENARIOS, default='drift')
    parser.add_argument('--as-of')
    parser.add_argument('--rule-bundle', default='/workspace/fallback/regla_R_198')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    policy, k = ethics_policy(), load_policy().k
    if args.fixture:
        result = fixture_audit(args.fixture, args.model, args.reference, policy['edad'], k)
    else:
        store = Store(os.getenv('SIMULATIONS_DIR', '/workspace/simulations'), args.simulation_id)
        result = live_audit(store, args.scenario, args.as_of, args.rule_bundle, policy, k)
    value = canonical_json(result) + '\n'
    if args.output:
        args.output.write_text(value)
    else:
        print(value, end='')


if __name__ == '__main__':
    main()
