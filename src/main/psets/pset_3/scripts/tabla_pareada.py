"""Comparación pareada por pliegue (desde docs/corridas.csv; no entrena ni toca la prueba).

Uso (desde pset_3/):  python scripts/tabla_pareada.py
Escribe docs/comparacion_pareada.csv. Para cada par (A, B) resta la PR-AUC por evento de B a la de A
en cada uno de los 4 pliegues de la CV y resume esas diferencias: media, desviación y t = media /
(desviación / √n). La desviación de las diferencias no incluye la deriva entre pliegues (que afecta
por igual a A y a B), así que es la escala correcta para decidir si A supera a B.

Con 4 pliegues hay 3 grados de libertad: |t| > 3,18 equivale a p < 0,05 bilateral. Los pliegues son
expansivos (comparten datos de entrenamiento), así que t es orientativo, no una prueba formal.
"""
from pathlib import Path

import numpy as np
import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
PLIEGUES = [f"metrics.cv_pr_auc_evento_pliegue{i}" for i in range(4)]
PARES = [("xgboost_optimizado", "xgboost"), ("bosque_optimizado", "bosque"), ("mlp_optimizado", "mlp"),
         ("xgboost_optimizado", "regla_R_198"), ("bosque_optimizado", "regla_R_198"),
         ("xgboost_optimizado", "bosque_optimizado"), ("xgboost", "xgboost_sin_degradacion"),
         ("logistica", "logistica_sin_degradacion")]

c = pd.read_csv(RAIZ / "docs" / "corridas.csv", low_memory=False)
c = c[c["tags.estado"] != "reemplazada"]                 # solo corridas vigentes
c = c[c["tags.mlflow.parentRunId"].isna()]               # sin las hijas del tuning
por_nombre = c.set_index("tags.mlflow.runName")[PLIEGUES].astype(float)
assert por_nombre.index.is_unique, "Hay nombres de corrida vigentes repetidos"

filas = []
for a, b in PARES:
    d = por_nombre.loc[a].to_numpy() - por_nombre.loc[b].to_numpy()
    std = d.std(ddof=1)
    filas.append({"A": a, "B": b, "diferencia_media": d.mean(), "std_diferencias": std,
                  "t_3gl": d.mean() / (std / np.sqrt(len(d))), "pliegues_A_mejor": int((d > 0).sum()),
                  **{f"dif_pliegue{i}": v for i, v in enumerate(d)}})
tabla = pd.DataFrame(filas)
tabla.to_csv(RAIZ / "docs" / "comparacion_pareada.csv", index=False, float_format="%.6f")
print(tabla.round(4).to_string(index=False))
