"""Create promotion evidence from real mature heldout scores, using the CV budget policy."""
import hashlib
import importlib
import os
from pathlib import Path
import sys
import math
import numpy as np
import pandas as pd
from operational.json import canonical_json
from retraining.evidence import Evaluation


def evaluate_scores(frame: pd.DataFrame, metadata: dict, k: int, csv_path: str | Path) -> Evaluation:
    data=frame.copy();data['OBSERVATION_DATE']=pd.to_datetime(data.OBSERVATION_DATE)
    start,end=pd.Timestamp(metadata['window_start']),pd.Timestamp(metadata['window_end'])
    if data.empty or not data.OBSERVATION_DATE.between(start,end).all():raise ValueError('Score rows outside shared evaluation window')
    if data.duplicated(['SSD_KEY','OBSERVATION_DATE']).any():raise ValueError('Duplicate heldout SSD-day')
    if not data.TARGET_30D.isin([0,1]).all() or not np.isfinite(data.score).all() or not data.score.between(0,1).all():raise ValueError('Need known labels and finite probability scores')
    source=Path(os.getenv('TRAINING_SOURCE_DIR',str(Path(__file__).resolve().parents[1]/'training')))
    sys.path.insert(0,str(source));pl=importlib.import_module('src.pipeline')
    table=pd.read_csv(csv_path);g=table[(table.corrida==metadata['cv_model'])&(table.k==k)]
    if len(g)!=4 or g.alertas_por_1000_cv.nunique()!=1:raise ValueError('Missing or inconsistent CV business budget')
    budget=float(g.alertas_por_1000_cv.iloc[0])
    result=pl.costo_con_presupuesto(data.SSD_KEY,data.OBSERVATION_DATE,data.DAYS_TO_FAILURE,data.score,
      pd.DataFrame([{'k':k,'alertas_por_1000':budget}])).iloc[0]
    labels=data[['SSD_KEY','OBSERVATION_DATE','DAYS_TO_FAILURE','TARGET_30D']].sort_values(['SSD_KEY','OBSERVATION_DATE']).copy()
    labels['SSD_KEY']=labels.SSD_KEY.astype(str);labels['OBSERVATION_DATE']=labels.OBSERVATION_DATE.dt.strftime('%Y-%m-%d')
    labels['DAYS_TO_FAILURE']=pd.to_numeric(labels.DAYS_TO_FAILURE).astype(float)
    labels['TARGET_30D']=labels.TARGET_30D.astype(float)
    label_records=labels.astype(object).where(labels.notna(),None).to_dict('records')
    evidence=Evaluation(**metadata,k=k,rows=len(data),labels_sha256=hashlib.sha256(canonical_json(label_records).encode()).hexdigest(),
      exposure_ssd_months=pl.ssd_meses(data.SSD_KEY,data.OBSERVATION_DATE),alerts=int(result.alertas),hits=int(result.aciertos),events=int(result.eventos),
      budget_per_1000=budget,operating_threshold=float(result.tau) if math.isfinite(result.tau) else None)
    evidence.validate();return evidence
