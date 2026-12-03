"""Event metrics use the complete mature prefix, preserving 30-day episode continuity."""
import importlib
import math
import os
from pathlib import Path
import sys
import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score


def evaluate_histories(frame: pd.DataFrame, threshold: float, batch_id: int) -> dict:
    if frame.duplicated(['SSD_KEY','OBSERVATION_DATE']).any():
        raise ValueError("Duplicated SSD-day in evaluation")
    batch=frame[frame.BATCH_ID==batch_id]
    labeled=frame[frame.TARGET_30D.notna()].copy()
    labeled_batch=batch[batch.TARGET_30D.notna()]
    result={'scope':'cumulative_mature_prefix','batch_rows':len(batch),
            'batch_labeled_rows':len(labeled_batch),'batch_unlabeled_rows':int(batch.TARGET_30D.isna().sum()),
            'batch_positive_rows':int((labeled_batch.TARGET_30D==1).sum()),
            'batch_negative_rows':int((labeled_batch.TARGET_30D==0).sum()),
            'batch_row_ap':None,'pr_auc_evento':None,'eventos':0}
    if labeled_batch.TARGET_30D.nunique()==2:
        result['batch_row_ap']=float(average_precision_score(labeled_batch.TARGET_30D,labeled_batch.PROBABILIDAD))
    if labeled.empty:
        result['status']='no_mature_labels';return result
    source=Path(os.getenv('TRAINING_SOURCE_DIR',str(Path(__file__).resolve().parents[1]/'training')))
    sys.path.insert(0,str(source))
    pl=importlib.import_module('src.pipeline')
    labeled['OBSERVATION_DATE']=pd.to_datetime(labeled.OBSERVATION_DATE)
    labeled['DAYS_TO_FAILURE']=pd.to_numeric(labeled.DAYS_TO_FAILURE,errors='raise')
    curve=pl.curva_evento(labeled.SSD_KEY,labeled.OBSERVATION_DATE,labeled.DAYS_TO_FAILURE,labeled.PROBABILIDAD)
    operating=pl.metricas_evento(labeled.SSD_KEY,labeled.OBSERVATION_DATE,labeled.DAYS_TO_FAILURE,labeled.PROBABILIDAD,threshold)
    exposure=pl.ssd_meses(labeled.SSD_KEY,labeled.OBSERVATION_DATE)
    result.update(operating)
    result.update({'pr_auc_evento':float(curve.pr_auc) if math.isfinite(curve.pr_auc) else None,
                   'exposure_ssd_months':exposure,
                   'cost_by_k':{str(k):float(pl.costo_por_1000(operating['alertas'],operating['aciertos'],operating['eventos'],exposure,k)) for k in range(1,51)},
                   'status':'evaluated' if operating['eventos'] else 'no_anticipatable_events'})
    return result
