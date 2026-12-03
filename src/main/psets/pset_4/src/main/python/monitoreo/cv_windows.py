"""Re-express dated PSet 3 OOF predictions as month-anchored production prefixes.

No final-model predictions on training data are accepted as a replacement for OOF.
Reference windows can share SSDs; their spread is descriptive, not independent trials.
"""
import hashlib
import importlib
import json
import math
import os
from pathlib import Path
import sys
import numpy as np
import pandas as pd


def build_reference(oof, manifest, metadata, min_events=20):
    expected={'SSD_KEY','OBSERVATION_DATE','DAYS_TO_FAILURE','TARGET_30D','score','pliegue'}
    if not expected.issubset(oof.columns):raise ValueError('Incomplete PSet 3 OOF schema')
    if metadata['run_id']!='01d872ac943c4a82803021a442e6a852':raise ValueError('OOF must belong to champion tuning run')
    if manifest['config']['contract']['run_id']!='ee39486d8f394a31898a059488f704eb':raise ValueError('Unsupported final model/OOF mapping')
    data=oof.copy();data['OBSERVATION_DATE']=pd.to_datetime(data.OBSERVATION_DATE)
    dates=data.OBSERVATION_DATE
    expected_fold=(dates.dt.month-2)//2
    if not ((dates.dt.year==2019) & dates.dt.month.between(2,9) & (data.pliegue==expected_fold)).all():
        raise ValueError('OOF dates do not match the recorded PSet 3 validation folds')
    if data.duplicated(['SSD_KEY','OBSERVATION_DATE']).any():raise ValueError('Duplicated OOF SSD-day')
    if not np.isfinite(data.score).all() or not data.score.between(0,1).all():raise ValueError('Invalid OOF scores')
    if not data.TARGET_30D.isin([0,1]).all():raise ValueError('OOF targets must be binary and known')
    source=Path(os.getenv('TRAINING_SOURCE_DIR',str(Path(__file__).resolve().parents[1]/'training')))
    sys.path.insert(0,str(source));pl=importlib.import_module('src.pipeline')
    limit=manifest['config']['disk_limit'];months=[]
    # Month anchors prevent crossing the fold-model boundary or mixing folds in a curve.
    for month,group in data.groupby(data.OBSERVATION_DATE.dt.to_period('M')):
        start=month.start_time;end=month.end_time.normalize()
        if group.pliegue.nunique()!=1:raise ValueError('Month crosses fold boundary')
        if group.OBSERVATION_DATE.min()!=start or group.OBSERVATION_DATE.max()!=end:
            continue  # Do not disguise partial OOF months as complete reference windows.
        keys=sorted(group.SSD_KEY.unique(),key=lambda k:(hashlib.sha256(str(k).encode()).hexdigest(),str(k)))
        if limit and len(keys)<limit:continue
        keys=keys[:limit] if limit else keys
        months.append((str(month),group[group.SSD_KEY.isin(keys)],start,end))
    windows={}
    origin=pd.Timestamp('2019-11-01')
    for batch in manifest['batches']:
        offset=(pd.Timestamp(batch['end'])-origin).days
        values=[];details=[]
        for month,group,start,end in months:
            stop=start+pd.Timedelta(days=offset)
            if stop>end:continue
            prefix=group[group.OBSERVATION_DATE<=stop]
            curve=pl.curva_evento(prefix.SSD_KEY,prefix.OBSERVATION_DATE,prefix.DAYS_TO_FAILURE,prefix.score)
            detail={'month':month,'fold':int(group.pliegue.iloc[0]),'days':offset+1,'rows':len(prefix),'events':int(curve.eventos),
                    'pr_auc_evento':float(curve.pr_auc) if math.isfinite(curve.pr_auc) else None}
            details.append(detail)
            if curve.eventos>=min_events and math.isfinite(curve.pr_auc):values.append(float(curve.pr_auc))
        sufficient=len(values)>=4
        windows[str(batch['batch_id'])]={'days':offset+1,'values':values,'windows':details,
            'mean':float(np.mean(values)) if values else None,'std':float(np.std(values,ddof=1)) if len(values)>1 else None,
            'lower_quantile':float(np.quantile(values,.10)) if sufficient else None,
            'reference_support_sufficient':sufficient}
    return {'schema_version':1,'scope':'cumulative_mature_prefix','source':'dated_pset3_oof',
      'oof_run_id':metadata['run_id'],'model_run_id':manifest['config']['contract']['run_id'],
      'disk_limit':limit,'min_events':min_events,'quantile':.10,'minimum_reference_windows':4,
      'warning':'Provisional descriptive lower tail; repeated SSDs/month windows and selected tuning configuration prevent an independent false-alarm guarantee. Includes original training protocol defect.',
      'windows':windows}



def select_window(reference,manifest,batch_id,original_cv):
    if reference['model_run_id']!=manifest['config']['contract']['run_id']:
        raise ValueError('Window CV/model identity mismatch')
    if reference['disk_limit']!=manifest['config']['disk_limit']:
        raise ValueError('Window CV/cohort size mismatch')
    if reference['scope']!='cumulative_mature_prefix' or reference['source']!='dated_pset3_oof':
        raise ValueError('Unsupported reference scope')
    window=reference['windows'][str(batch_id)]
    days=(pd.Timestamp(manifest['batches'][batch_id-1]['end'])-pd.Timestamp('2019-11-01')).days+1
    if days!=window['days']:raise ValueError('Window length mismatch')
    return {**original_cv,'original_cv_mean':original_cv['mean'],'original_cv_std':original_cv['std'],
      'mean':window['mean'] if window['mean'] is not None else original_cv['mean'],
      'std':window['std'] if window['std'] is not None else original_cv['std'],
      'same_window':window['reference_support_sufficient'],
      'threshold_method':'empirical_oof_lower_quantile','lower_quantile':window['lower_quantile'],
      'reference_support_sufficient':window['reference_support_sufficient'],
      'window_days':days,'oof_sha256':reference.get('oof_sha256'),'oof_warning':reference['warning']}


def read_oof(path):
    path=Path(path)
    columns=['SSD_KEY','OBSERVATION_DATE','DAYS_TO_FAILURE','TARGET_30D','score','pliegue']
    if '.csv' in path.suffixes:
        header=pd.read_csv(path,nrows=0).columns
        if not set(columns).issubset(header):
            raise ValueError('CSV is not dated OOF: need SSD/date/target/days-to-failure/score/fold; cost aggregates cannot reconstruct windows')
        return pd.read_csv(path,usecols=columns,dtype={'SSD_KEY':'string'},parse_dates=['OBSERVATION_DATE'])
    return pd.read_parquet(path,columns=columns)

def main():
    import argparse
    parser=argparse.ArgumentParser();parser.add_argument('--oof',required=True);parser.add_argument('--metadata',required=True)
    parser.add_argument('--simulation-dir',required=True);parser.add_argument('--output',required=True);parser.add_argument('--min-events',type=int,default=20);args=parser.parse_args()
    if args.min_events<1:raise ValueError('min-events must be positive')
    path=Path(args.oof);root=Path(args.simulation_dir)
    result=build_reference(read_oof(path),json.loads((root/'manifest.json').read_text()),json.loads(Path(args.metadata).read_text()),min_events=args.min_events)
    digest=hashlib.sha256()
    with path.open('rb') as source:
        for chunk in iter(lambda:source.read(8*1024*1024),b''):digest.update(chunk)
    result['oof_sha256']=digest.hexdigest()
    target=Path(args.output)
    import tempfile
    from operational.filesystem import sync_directory
    temporary=None
    try:
        with tempfile.NamedTemporaryFile(mode='w',dir=target.parent,prefix='.cv-reference-',delete=False) as out:
            temporary=Path(out.name)
            json.dump(result,out,indent=2,allow_nan=False);out.flush();os.fsync(out.fileno())
        os.link(temporary,target)  # Atomic publication without overwriting a frozen reference.
        sync_directory(target.parent,'kestra')
    finally:
        if temporary is not None:temporary.unlink(missing_ok=True)

if __name__=='__main__':main()
