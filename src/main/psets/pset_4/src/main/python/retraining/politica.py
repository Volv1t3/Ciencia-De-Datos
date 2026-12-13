"""Política versionada sobre prefijos maduros de una simulación."""
from dataclasses import asdict, dataclass
from datetime import date, timedelta
import math
import os
from pathlib import Path

import yaml


CONFIG = Path(os.getenv('RETRAINING_CONFIG_DIR') or Path(__file__).resolve().parents[3] / 'res/config/retraining')


@dataclass(frozen=True)
class Policy:
    version: int
    k: int
    consecutive_batches: int
    min_events: int
    calendar_every_batches: int
    embargo_days: int

    def __post_init__(self):
        if any(type(value) is not int or value < 1 for value in asdict(self).values()):
            raise ValueError('La política requiere enteros positivos')
        if self.version != 1 or self.embargo_days != 30 or self.k > 50:
            raise ValueError('Versión, horizonte o k incompatible con el contrato de evaluación')


def load_policy():
    return Policy(**yaml.safe_load((CONFIG / 'politica.yml').read_text()))


def economic_status(metrics, policy):
    events = metrics.get('eventos', 0)
    exposure = metrics.get('exposure_ssd_months')
    cost = metrics.get('cost_by_k', {}).get(str(policy.k))
    if events < policy.min_events or exposure is None or not math.isfinite(exposure) or exposure <= 0:
        return None, None, None
    baseline = 1000 * policy.k * events / exposure
    if cost is None or not math.isfinite(cost) or cost < 0:
        return None, cost, baseline
    return cost > baseline, cost, baseline


def performance_alert(metrics, policy):
    failed, cost, baseline = economic_status(metrics, policy)
    if failed:
        return {
            'metric': 'costo_vs_no_actuar', 'value': cost, 'threshold': baseline,
            'window': 'prefijo_acumulado_maduro', 'severity': 'alta',
            'receiver': 'equipo_datos_modelo',
            'action': f'Revisar etiquetas y costo a k={policy.k}. Evaluar reentrenamiento si persiste {policy.consecutive_batches} lotes.',
        }
    return None


def mature_batches(batches, as_of):
    return [batch for batch in sorted(batches, key=lambda row: row['batch_id'])
            if batch.get('scored') and date.fromisoformat(batch['available_on']) <= as_of]


def metrics_by_batch(records, scenario):
    return {row['batch_id']: row.get('metrics', row) for row in records if row['scenario'] == scenario}


def trigger(batches, records, reports, scenario, as_of, policy, last_completed_batch=0):
    """Un prefijo sin soporte interrumpe la racha. Cada fila usa únicamente su propio prefijo."""
    evaluations = metrics_by_batch(records, scenario)
    statuses, streak, matured = [], [], []
    for batch in mature_batches(batches, as_of):
        bid = batch['batch_id']
        if bid <= last_completed_batch:
            continue
        metrics = evaluations.get(bid, {})
        cost_fell, cost, baseline = economic_status(metrics, policy)
        report = reports.get(bid, {})
        ap, bound = metrics.get('pr_auc_evento'), report.get('cv_lower_bound')
        cv_fell = None
        if (report.get('cv_comparable') is True and metrics.get('eventos', 0) >= policy.min_events
                and ap is not None and bound is not None and math.isfinite(ap) and math.isfinite(bound)):
            cv_fell = ap < bound
        failed = True if True in (cost_fell, cv_fell) else False if False in (cost_fell, cv_fell) else None
        if metrics.get('batch_labeled_rows', 0) > 0:
            matured.append(bid)
        if not streak or bid != streak[-1] + 1 or failed is not True:
            streak = []
        if failed is True:
            streak.append(bid)
        statuses.append({'batch_id': bid, 'eventos': metrics.get('eventos', 0),
                         'desempeno': {True: 'fallo', False: 'estable', None: 'desconocido'}[failed],
                         'costo': cost, 'costo_no_actuar': baseline, 'caida_pr_auc_cv': cv_fell})
    if len(streak) >= policy.consecutive_batches:
        reason, used = 'desempeno', streak[-policy.consecutive_batches:]
    elif len(matured) >= policy.calendar_every_batches:
        reason, used = 'calendario', matured
    else:
        reason, used = ('sin_lotes_maduros_evaluados' if not matured else 'sin_disparador'), matured
    return {'train': reason in {'desempeno', 'calendario'}, 'motivo': reason, 'batches': used,
            'evaluaciones': statuses, 'as_of': as_of.isoformat(), 'scenario': scenario,
            'last_completed_batch': last_completed_batch, 'policy': asdict(policy)}


def select_holdout(batches, records, scenario, as_of, policy, requested=None):
    evaluations = metrics_by_batch(records, scenario)
    choices = [batch for batch in mature_batches(batches, as_of)
               if evaluations.get(batch['batch_id'], {}).get('batch_labeled_rows', 0) > 0]
    if requested is not None:
        choices = [batch for batch in choices if batch['batch_id'] == requested]
    if not choices:
        raise ValueError('No hay un lote etiquetado y maduro para la comparación')
    batch = choices[-1]
    end = date.fromisoformat(batch['start']) - timedelta(days=policy.embargo_days + 1)
    return batch, end
