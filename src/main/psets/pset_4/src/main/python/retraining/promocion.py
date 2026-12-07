"""Paired economic CV spread is a promotion margin, never technical PR-AUC std."""
import hashlib
from pathlib import Path
import numpy as np
import pandas as pd
from retraining.evidence import Evaluation


def paired_variation(csv_path: str | Path, champion: str, challenger: str, k: int) -> dict:
    if type(k) is not int or not 1<=k<=50:raise ValueError("Specify a business k in 1..50")
    path=Path(csv_path);table=pd.read_csv(path)
    groups=[]
    for model in (champion,challenger):
        g=table[(table.corrida==model)&(table.k==k)].sort_values('pliegue')
        if len(g)!=4 or set(g.pliegue)!={0,1,2,3}:raise ValueError('Need four unique matched CV folds')
        if not np.isfinite(g[['costo','eventos','costo_sin_modelo','alertas_por_1000_cv']].to_numpy()).all():raise ValueError('Nonfinite CV evidence')
        if (g.eventos<=0).any() or (g.costo_sin_modelo<=0).any() or (g.costo<0).any():raise ValueError('Invalid CV costs/events')
        if g.alertas_por_1000_cv.nunique()!=1:raise ValueError('Inconsistent pooled-OOF budget')
        groups.append(g)
    a,b=groups
    ea=1000*k*a.eventos.to_numpy()/a.costo_sin_modelo.to_numpy()
    eb=1000*k*b.eventos.to_numpy()/b.costo_sin_modelo.to_numpy()
    if not np.array_equal(a.eventos.to_numpy(),b.eventos.to_numpy()) or not np.allclose(ea,eb,rtol=1e-9):raise ValueError('CV folds do not share event population/exposure')
    delta=a.costo.to_numpy()-b.costo.to_numpy()
    return {'source_sha256':hashlib.sha256(path.read_bytes()).hexdigest(),
      'champion_cv_model':champion,'challenger_cv_model':challenger,'k':k,
      'paired_cost_differences':delta.tolist(),'cv_improvement_mean':float(delta.mean()),
      'paired_cost_std':float(delta.std(ddof=1)),
      'margin_source':'champion_cost_std' if champion==challenger else 'paired_difference_std',
      'variability_margin':float(a.costo.std(ddof=1)) if champion==challenger else float(delta.std(ddof=1)),
      'champion_budget':float(a.alertas_por_1000_cv.iloc[0]),'challenger_budget':float(b.alertas_por_1000_cv.iloc[0])}


def decide(champion: Evaluation, challenger: Evaluation, csv_path: str | Path) -> dict:
    champion.validate();challenger.validate()
    for field in ('model_name','dataset_sha256','labels_sha256','window_start','window_end','as_of','k','rows','events','policy'):
        if getattr(champion,field)!=getattr(challenger,field):raise ValueError('Comparison mismatch: '+field)
    if champion.version==challenger.version or champion.run_id==challenger.run_id:raise ValueError('Compare distinct registered models')
    if not np.isclose(champion.exposure_ssd_months,challenger.exposure_ssd_months,rtol=1e-12):raise ValueError('Comparison exposure mismatch')
    cv=paired_variation(csv_path,champion.cv_model,challenger.cv_model,champion.k)
    if not np.isclose(champion.budget_per_1000,cv['champion_budget'],rtol=1e-9) or not np.isclose(challenger.budget_per_1000,cv['challenger_budget'],rtol=1e-9):raise ValueError('Evaluation policy differs from economic CV policy')
    improvement=champion.cost-challenger.cost
    passed=improvement>cv['variability_margin']
    return {'eligible':bool(passed),'reason':'economic_improvement_exceeds_paired_cv_std' if passed else 'insufficient_economic_improvement',
      'rule':'Economic improvement > CV business variability margin, strict; paired differences for distinct CV models, champion cost std for a shared historical CV profile',
      'improvement':improvement,'required_margin':cv['variability_margin'],'cv':cv,
      'champion':champion.to_dict(),'challenger':challenger.to_dict(),
      'warning':'Four folds provide a descriptive variability margin, not a significance guarantee. Aggregated CSV alone does not authorize promotion.'}
