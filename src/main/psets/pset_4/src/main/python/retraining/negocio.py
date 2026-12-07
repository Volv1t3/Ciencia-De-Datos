"""Costo de operación por lote y prefijo, con la continuidad de episodios de PSet 3."""
import argparse
from contextlib import closing
from datetime import date
import json
import os
from pathlib import Path
import sqlite3

import numpy as np

from operational.json import canonical_json
from retraining.evaluacion import cv_budget, training_module
from retraining.politica import load_policy, mature_batches, metrics_by_batch
from retraining.reentrenar import REGISTRY_CONFIG, attempts
from retraining.respaldo import RULE_FEATURE, RULE_NAME, budget_threshold
from simulacion.drift import SCENARIOS
from simulacion.storage import Store


def journal_markers(store, scenario):
    markers = {}
    database = store.directory / 'monitoring.sqlite3'
    if database.is_file():
        with closing(sqlite3.connect(f'{database.resolve().as_uri()}?mode=ro', uri=True)) as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='training_events'").fetchone():
                for kind, payload in db.execute('SELECT kind,payload FROM training_events ORDER BY occurred_at'):
                    event = json.loads(payload)
                    if event.get('scenario') == scenario:
                        identity = event['training_execution_id']
                        marker = markers.setdefault(identity, {'attempt': identity, 'batch_id': event.get('batch_id'),
                                                               'as_of': event.get('logical_at')})
                        marker['training_state'] = kind
                        marker['training_run_id'] = event.get('training_run_id')
    for attempt in attempts(store):
        comparison = attempt.read('comparison.json')
        if comparison and comparison['scenario'] == scenario:
            identity = comparison['attempt']
            review = attempt.read('review.json', {})
            status = review.get('status', 'en_revision')
            marker = markers.setdefault(identity, {'attempt': identity, 'batch_id': comparison['trigger_batch'],
                                                   'as_of': comparison['as_of']})
            marker.update(status=status, holdout_batch=comparison['holdout_batch'],
                          eligible=comparison['eligible'], mejora_en_holdout=comparison['improvement'],
                          costo_champion_holdout=comparison['champion']['cost_per_1000_ssd_months'],
                          costo_challenger_holdout=comparison['challenger']['cost_per_1000_ssd_months'],
                          cambio_en_servicio=status == 'promovido',
                          motivo=review.get('request', {}).get('reason'))
    return list(markers.values())


def business_table(batches, records, scenario, k, rule=None, markers=()):
    """Diferencia numeradores y exposición entre prefijos; la normalización viene al final."""
    evaluations = metrics_by_batch(records, scenario)
    rows, previous = [], None
    for batch in sorted(batches, key=lambda b: b['batch_id']):
        bid = batch['batch_id']
        metrics = evaluations.get(bid, {})
        exposure = metrics.get('exposure_ssd_months') or 0
        events, alerts, hits = (metrics.get(name, 0) for name in ('eventos', 'alertas', 'aciertos'))
        rule_metrics = (rule or {}).get(bid)
        cumulative = {'modelo': alerts - hits + k * (events - hits), 'sin_actuar': k * events,
                      'regla': None, 'alertas': alerts, 'aciertos': hits, 'eventos': events}
        if rule_metrics is not None:
            if rule_metrics['eventos'] != events:
                raise ValueError('La regla y el modelo deben usar los mismos eventos')
            rule_alerts, rule_hits = rule_metrics['alertas'], rule_metrics['aciertos']
            cumulative['regla'] = rule_alerts - rule_hits + k * (events - rule_hits)
        consecutive = previous and previous['batch_id'] == bid - 1 and previous['exposure'] > 0
        if bid == 1:
            prev_exp = 0
            prev_counts = dict.fromkeys(cumulative, 0)
        elif consecutive:
            prev_exp = previous['exposure']
            prev_counts = previous['counts']
        else:
            prev_exp, prev_counts = exposure, {}
        delta = exposure - prev_exp
        increments = {name: cumulative[name] - prev_counts[name]
                      if delta > 0 and cumulative[name] is not None and prev_counts.get(name) is not None else None
                      for name in cumulative}
        rows.append({
            'batch_id': bid, 'inicio': batch['start'], 'fin': batch['end'],
            'exposicion_acum': exposure or None, 'exposicion_lote': delta if delta > 0 else None,
            **{f'{name}_acum': (1000 * cumulative[name] / exposure
                                if exposure and cumulative[name] is not None else None)
               for name in ('modelo', 'regla', 'sin_actuar')},
            **{f'{name}_lote': (1000 * increments[name] / delta if increments[name] is not None else None)
               for name in ('modelo', 'regla', 'sin_actuar')},
            **{f'{name}_acum': cumulative[name] if exposure else None for name in ('alertas', 'aciertos', 'eventos')},
            **{f'{name}_lote': increments[name] for name in ('alertas', 'aciertos', 'eventos')},
            'reentrenamientos': [marker for marker in markers if marker['batch_id'] == bid],
        })
        previous = {'batch_id': bid, 'exposure': exposure, 'counts': cumulative}
    return rows


def evaluate_rule(frame, batches, model, budget):
    if frame.empty or not frame.R_198_PRESENT.all() or not frame[RULE_FEATURE].notna().any():
        return None, 'R_198_no_disponible_en_SIMULACION_FEATURES'
    data = frame.loc[frame.TARGET_30D.isin([0, 1])]
    if data.empty:
        return None, 'sin_labels_maduros'
    pl = training_module('pipeline')
    scores = model.predict_proba(data[[RULE_FEATURE]])[:, 1]
    tau = budget_threshold(data, scores, budget)
    if tau is None:
        tau = np.inf  # Cero episodios factibles a este presupuesto; solo para el análisis.
    by_batch = {}
    for batch in batches:
        in_prefix = data.BATCH_ID <= batch['batch_id']
        prefix = data.loc[in_prefix]
        if not prefix.empty:
            by_batch[batch['batch_id']] = pl.metricas_evento(
                prefix.SSD_KEY, prefix.OBSERVATION_DATE, prefix.DAYS_TO_FAILURE, scores[in_prefix], tau)
    return by_batch, 'disponible'


def live_records(store, as_of):
    manifest = store.read('manifest.json')
    if not manifest:
        raise ValueError('Primero ejecutar produccion_lotes y madurar los targets')
    clock = date.fromisoformat(as_of or manifest['clock'])
    if clock > date.fromisoformat(manifest['clock']):
        raise ValueError('El corte requiere avanzar el reloj y materializar la evaluación')
    return manifest, clock, mature_batches(manifest['batches'], clock), store.read('evaluations.json', [])


def live_rule(manifest, batches, scenario, clock, bundle, k):
    if not bundle or not (Path(bundle) / 'fallback.json').is_file():
        return None, 'CDF_ajustada_de_regla_R_198_no_disponible'
    if not batches:
        return None, 'sin_lotes_maduros'
    import mlflow.sklearn

    from simulacion.repository import Repository

    bundle = Path(bundle)
    metadata = json.loads((bundle / 'fallback.json').read_text())
    budget = cv_budget(REGISTRY_CONFIG / 'costo_por_pliegue.csv', RULE_NAME, k)
    if (metadata.get('name') != RULE_NAME or metadata.get('k') != k
            or not np.isclose(metadata.get('budget_per_1000', 0), budget, rtol=1e-9, atol=0)):
        raise ValueError('Bundle incompatible con la política histórica de regla_R_198')
    repo = Repository(manifest['config']['source'])
    data = repo.labeled_prefix(manifest, batches[-1], scenario, clock, audit_features=True)
    if len(data) != sum(batch['expected_rows'] for batch in batches):
        raise ValueError('Join de predicciones y features incompleto')
    model = mlflow.sklearn.load_model(str(bundle / 'model'))
    return evaluate_rule(data, batches, model, budget)


def offline_report(evidence, scenario, k, markers=()):
    batches = mature_batches(evidence['batches'], date.fromisoformat(evidence['clock']))
    return {'simulation_id': evidence['simulation_id'], 'scenario': scenario, 'k': k,
            'as_of': evidence['clock'], 'regla_estado': 'R_198_no_exportado_en_evidencia_versionada',
            'rows': business_table(batches, evidence['evaluations'], scenario, k, markers=markers),
            'reentrenamientos': list(markers)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--simulation-id')
    source.add_argument('--evidence', type=Path)
    parser.add_argument('--scenario', choices=SCENARIOS, default='drift')
    parser.add_argument('--as-of')
    parser.add_argument('--rule-bundle', default='/workspace/fallback/regla_R_198')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    k = load_policy().k
    if args.evidence:
        result = offline_report(json.loads(args.evidence.read_text()), args.scenario, k)
    else:
        store = Store(os.getenv('SIMULATIONS_DIR', '/workspace/simulations'), args.simulation_id)
        manifest, clock, batches, records = live_records(store, args.as_of)
        rule, state = live_rule(manifest, batches, args.scenario, clock, args.rule_bundle, k)
        markers = journal_markers(store, args.scenario)
        result = {'simulation_id': args.simulation_id, 'scenario': args.scenario, 'k': k,
                  'as_of': clock.isoformat(), 'regla_estado': state,
                  'rows': business_table(batches, records, args.scenario, k, rule, markers),
                  'reentrenamientos': markers}
    value = canonical_json(result) + '\n'
    if args.output:
        args.output.write_text(value)
    else:
        print(value, end='')


if __name__ == '__main__':
    main()
