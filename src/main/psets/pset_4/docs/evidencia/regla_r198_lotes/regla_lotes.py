"""Regla R_198 lote por lote sobre la cohorte de la simulación nov2019_2048ssd_20261202.

Reproduce el modo live de retraining/negocio.py (evaluate_rule + business_table) con la caché del PSet 3:
la regla se ajusta como export_rule (15 % de discos del histórico) y el umbral sale del presupuesto de CV.
"""
import hashlib, json, sys, time
from datetime import date
from pathlib import Path
import numpy as np, pandas as pd

REPO = Path('/home/fteran/cd_master/src/main/psets/pset_4')
CACHE = Path('/home/fteran/pset3_datos/cache_R')
OUT = Path('/home/fteran/regla_R198_lotes.json')
sys.path.insert(0, str(REPO / 'src/main/python/training'))
from src import pipeline as pl, datos  # noqa: E402

t0 = time.time(); log = lambda *a: print(f'[{time.time()-t0:7.1f}s]', *a, flush=True)
K, RULE, FEAT = 20, 'regla_R_198', 'R_198'
ev = json.loads((REPO / 'docs/evidencia/simulacion_2048ssd_live.json').read_text())
batches = ev['batches']

meta = pd.read_parquet(CACHE / 'meta.parquet')
keys = pd.read_parquet(CACHE / 'ssd_keys.parquet').SSD_KEY.to_numpy()
cols = json.loads((CACHE / 'cache.json').read_text())['columnas']
j = cols.index(FEAT)
X = np.load(CACHE / 'X.npy', mmap_mode='r')
dates = pd.to_datetime(meta.OBSERVATION_DATE)
log('meta', len(meta))

# Cohorte: SSD con observaciones en nov 2019, ORDER BY SHA2(SSD_KEY,256), SSD_KEY LIMIT 2048 (simulacion/queries.py)
nov = (dates >= '2019-11-01') & (dates <= '2019-11-30')
codes = np.unique(meta.SSD_CODE.to_numpy()[nov.to_numpy()])
wanted = set(json.loads(Path('/home/fteran/cohorte_2048.json').read_text()))  # SQL exacto de simulacion/queries.py en Snowflake
code_of = {k: i for i, k in enumerate(keys)}
cohort = {code_of[k] for k in wanted if k in code_of}
assert len(wanted) == 2048
log('cohorte', len(wanted), 'en cache', len(cohort))

# Ajuste de la regla como respaldo.export_rule: entrenamiento [TRAINING_START, FIN_ENTRENAMIENTO], 15 % discos, seed 42
start = pd.Timestamp('2018-01-03'); end = pd.Timestamp(datos.FIN_ENTRENAMIENTO)
fit_idx = np.flatnonzero(((dates >= start) & (dates <= end)).to_numpy())
fit_meta = pd.DataFrame({'SSD_KEY': keys[meta.SSD_CODE.to_numpy()[fit_idx]], 'TARGET_30D': meta.TARGET_30D.to_numpy()[fit_idx]})
pos = pl.muestra_por_disco(fit_meta, 0.15, 42)
rows = np.sort(fit_idx[pos]); del fit_meta
log('filas de ajuste', len(rows))
r198 = np.empty(len(rows), dtype=np.float32)
for s in range(0, len(rows), 2_000_000):
    r198[s:s+2_000_000] = X[rows[s:s+2_000_000], j]
model = pl.ReglaUmbralSMART(atributo=FEAT).fit(pd.DataFrame({FEAT: r198}), None)
log('regla ajustada; referencia finita', len(model.referencia_))

# Datos de la simulación: cohorte, nov, etiquetados (evaluate_rule usa TARGET_30D en {0,1})
sel = np.flatnonzero((nov & meta.SSD_CODE.isin(cohort)).to_numpy())
data = pd.DataFrame({'SSD_KEY': keys[meta.SSD_CODE.to_numpy()[sel]], 'OBSERVATION_DATE': dates.to_numpy()[sel],
                     'DAYS_TO_FAILURE': meta.DAYS_TO_FAILURE.to_numpy()[sel], 'TARGET_30D': meta.TARGET_30D.to_numpy()[sel],
                     FEAT: X[sel, j]})
data['BATCH_ID'] = 0
for b in batches:
    data.loc[(data.OBSERVATION_DATE >= b['start']) & (data.OBSERVATION_DATE <= b['end']), 'BATCH_ID'] = b['batch_id']
data = data.sort_values(['OBSERVATION_DATE', 'SSD_KEY']).reset_index(drop=True)

# Validación de cohorte contra lo que registró el modelo
evals = {(e['scenario'], e['batch_id']): e['metrics'] for e in ev['evaluations']}
check = []
for b in batches:
    m = evals[('drift', b['batch_id'])]
    mine = int((data.BATCH_ID == b['batch_id']).sum())
    check.append({'batch_id': b['batch_id'], 'filas_etiquetadas_modelo': m['batch_labeled_rows'], 'filas_etiquetadas_regla': mine})
log('validacion', check)

budget = float(pd.read_csv(REPO / 'src/res/config/registry/costo_por_pliegue.csv').query('corrida==@RULE and k==@K').alertas_por_1000_cv.iloc[0])
scores = model.predict_proba(data[[FEAT]])[:, 1]
tau = pl.umbral_para_presupuesto(data.SSD_KEY, data.OBSERVATION_DATE, scores, budget)
log('presupuesto', budget, 'tau', tau)
by_batch = {}
for b in batches:
    inp = (data.BATCH_ID <= b['batch_id']).to_numpy()
    p = data.loc[inp]
    by_batch[b['batch_id']] = {k: (float(v) if isinstance(v, (np.floating, float)) else int(v) if isinstance(v, (np.integer, int)) else v)
                              for k, v in pl.metricas_evento(p.SSD_KEY, p.OBSERVATION_DATE, p.DAYS_TO_FAILURE, scores[inp], tau).items()}
log('regla por prefijo', by_batch)
OUT.write_text(json.dumps({'simulation_id': ev['simulation_id'], 'k': K, 'budget_per_1000': budget, 'tau': float(tau),
                           'fit_rows': int(len(rows)), 'validacion': check, 'regla_por_prefijo': by_batch}, indent=1, default=str))
log('OK', OUT)
