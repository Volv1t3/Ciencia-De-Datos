"""Freeze per-feature PSI thresholds using historical blocks, never the replay.

The raw training PSI is retained. Age additionally compares first-seen calendar
cohorts, removing deterministic elapsed time without changing model inputs.
"""
import argparse
from datetime import date
import hashlib
import json
from pathlib import Path
import numpy as np
import pandas as pd
from operational.json import canonical_json
from monitoreo.deriva import reference,compare

ANCHOR=date(2018,1,1)


def calendar_age(values,dates):
    if len(values)!=len(dates):raise ValueError('Every age needs its actual observation date')
    return [None if v is None or not np.isfinite(v) else float(v)-(date.fromisoformat(str(d)[:10])-ANCHOR).days for v,d in zip(values,dates)]


def apply(features: dict,inputs: list[dict],dates: list[str],artifact: dict) -> dict:
    name='DAYS_SINCE_FIRST_SEEN'
    result={k:dict(v) for k,v in features.items()}
    if name in result and name in artifact['feature_thresholds']:
        adjusted=compare(artifact['age_reference'],calendar_age([r[name] for r in inputs],dates))
        result[name].update(decision_psi=adjusted['psi'],decision_test=adjusted,
                            decision_basis='calendar_age_residual',raw_train_psi=features[name]['psi'])
    return result


def validate_binding(artifact: dict,ref: dict):
    if any(artifact[k]!=ref[k] for k in ('version','run_id','query_sha256')):
        raise ValueError('PSI calibration does not match the frozen model/reference')
    selected=set(artifact['feature_thresholds'])
    if not selected or not selected.issubset(ref['features']):raise ValueError('Unknown or empty feature calibration')
    if artifact.get('status') not in ('validated','partially_validated'):raise ValueError('PSI calibration has not passed independent controls')
    if any(selected.intersection(row['high_features']) for row in artifact['validation']):
        raise ValueError('Selected feature calibration failed independent controls')
    return artifact


def build(frame: pd.DataFrame,ref: dict,metadata: dict,*,warning_quantile=.95,alert_quantile=.99):
    if not 0<warning_quantile<alert_quantile<1:raise ValueError('Invalid quantiles')
    if metadata['reference_query_sha256']!=ref['query_sha256']:raise ValueError('Reference identity mismatch')
    frame=frame.copy();frame['OBSERVATION_DATE']=pd.to_datetime(frame['OBSERVATION_DATE'])
    if (frame.OBSERVATION_DATE.dt.month==7).any() or (frame.OBSERVATION_DATE>pd.Timestamp('2019-09-30')).any():
        raise ValueError('July embargo or post-cutoff data is forbidden for calibration')
    expected=set(ref['features'])
    if not expected.issubset(frame.columns):raise ValueError('Missing calibration columns')
    age=reference(calendar_age(ref['features']['DAYS_SINCE_FIRST_SEEN']['values'],metadata['reference_observation_dates']))
    blocks=[]
    for identity,block in frame.groupby('CONTROL_WINDOW',sort=True):
        start=block.OBSERVATION_DATE.min().date();end=block.OBSERVATION_DATE.max().date()
        if start<=date(2019,6,30)<end:continue
        split='fit' if end<=date(2019,6,30) else 'validation'
        if len(block)<100:continue
        values={name:compare(b,block[name].tolist())['psi'] for name,b in ref['features'].items()}
        values['DAYS_SINCE_FIRST_SEEN']=compare(age,calendar_age(block.DAYS_SINCE_FIRST_SEEN.tolist(),block.OBSERVATION_DATE.dt.date.tolist()))['psi']
        blocks.append({'window':int(identity),'start':str(start),'end':str(end),'rows':len(block),'split':split,'psi':values})
    fit=[b for b in blocks if b['split']=='fit'];validation=[b for b in blocks if b['split']=='validation']
    if len(fit)<20 or len(validation)<5:raise ValueError('Need >=20 fit and >=5 independent temporal validation blocks')
    thresholds={}
    for name in ref['features']:
        scores=[b['psi'][name] for b in fit]
        # Floors are effect-size defaults, empirical quantiles are feature-specific.
        warning=max(.10,float(np.quantile(scores,warning_quantile,method='higher')))
        alert=max(.25,float(np.quantile(scores,alert_quantile,method='higher')),warning)
        thresholds[name]={'warning':warning,'alert':alert,'fit_windows':len(fit)}
    validation_rows=[]
    for b in validation:
        high=[n for n,p in b['psi'].items() if p>thresholds[n]['alert']]
        warning=[n for n,p in b['psi'].items() if thresholds[n]['warning']<p<=thresholds[n]['alert']]
        validation_rows.append({k:v for k,v in b.items() if k!='psi'}|{'high_features':high,'warning_features':warning})
    # Explicit conservative deployment gate. Do not call these false positives:
    # historical controls may contain real temporal or coverage drift.
    passed=all(not b['high_features'] for b in validation_rows)
    result={'version':ref['version'],'run_id':ref['run_id'],'query_sha256':ref['query_sha256'],
      'schema_version':1,'status':'validated' if passed else 'validation_failed',
      'method':'per_feature_block_empirical_quantiles_with_effect_size_floors',
      'warning_quantile':warning_quantile,'alert_quantile':alert_quantile,
      'fit_period':['2019-01-01','2019-06-30'],'validation_period':['2019-08-01','2019-09-30'],
      'excluded_months':['2019-07'],'replay_used_for_fit':False,
      'source':metadata,'age_reference':age,'feature_thresholds':thresholds,
      'fit_windows':len(fit),'validation_windows':len(validation),'validation':validation_rows,
      'fit_scores':blocks,
      'limitations':['Reference is a 128-SSD sample, controls a separate 512-SSD sample',
        'Adjacent temporal blocks and repeated SSDs are dependent; quantiles do not guarantee a family-wise error rate',
        'Calendar age residual monitors first-seen cohort composition and does not replace raw age PSI',
        'Historical controls are unaltered, not proven stationary ground truth']}
    result['calibration_id']=hashlib.sha256(canonical_json(result).encode()).hexdigest()
    return result


def select_validated_features(candidate: dict,names: list[str]) -> dict:
    """Activate only explicitly selected features that passed held-out controls.

    Other features retain their visible uncalibrated defaults, not candidate thresholds.
    """
    if not names or not set(names).issubset(candidate['feature_thresholds']):raise ValueError('Unknown selected features')
    if any(set(names).intersection(b['high_features']) for b in candidate['validation']):
        raise ValueError('Cannot activate a feature that failed validation')
    result={**candidate,'feature_thresholds':{n:candidate['feature_thresholds'][n] for n in names},
       'status':'partially_validated','parent_calibration_id':candidate['calibration_id'],
       'enabled_features':names,'unresolved_features':sorted(set(candidate['feature_thresholds'])-set(names))}
    result.pop('calibration_id',None)
    result.pop('fit_scores',None)
    result['source']={k:v for k,v in result.get('source',{}).items() if k!='reference_observation_dates'}
    result['calibration_id']=hashlib.sha256(canonical_json(result).encode()).hexdigest()
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--simulation-dir',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();root=args.simulation_dir
    result=build(pd.read_parquet(root/'psi_controls.parquet'),json.loads((root/'monitoring_reference.json').read_text()),
                 json.loads((root/'psi_controls_source.json').read_text()))
    with args.output.open('x') as f:f.write(canonical_json(result)+'\n')
    print(canonical_json({k:result[k] for k in ('calibration_id','status','fit_windows','validation_windows')}))


if __name__=='__main__':main()
