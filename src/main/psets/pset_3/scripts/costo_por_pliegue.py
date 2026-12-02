"""Métrica de negocio (costo por 1.000 SSD-mes) por pliegue de la CV, con su media y desviación.

Uso (en el contenedor, desde pset_3/):
    python scripts/costo_por_pliegue.py

Para cada corrida vigente de los notebooks 03 y 04 (OOF en /datos/oof/03 y /datos/oof/04):
1. Con todas sus predicciones OOF se elige, para cada k en [1, 50], el presupuesto de alertas por
   1.000 SSD-mes que minimiza el costo. Es el mismo criterio del notebook 05 (`presupuestos_por_k`).
2. En cada pliegue de validación se emite ese presupuesto (umbral buscado sin etiquetas) y se mide el
   costo con C_FP = 1 y C_FN = k, junto con el costo de no alertar nunca.
3. Se reporta la media y la desviación estándar (ddof = 1, como la PR-AUC de la CV) entre los 4
   pliegues, y el ahorro frente a no alertar.

No entrena ni toca la prueba. Salidas:
    docs/costo_por_pliegue.csv          una fila por corrida, k y pliegue
    docs/costo_cv_resumen.csv           media y std por corrida y k
"""
import os
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from src import pipeline as pl  # noqa: E402

DATOS = Path(os.environ.get("DATOS_DIR", "/datos"))
CORRIDAS = {"03": ["dummy", "regla_R_198", "sin_temporales", "logistica", "bosque", "xgboost", "mlp", "tabpfn"],
            "04": ["xgboost_optimizado", "bosque_optimizado", "mlp_optimizado"]}

filas = []
for carpeta, nombres in CORRIDAS.items():
    for nombre in nombres:
        o = pd.read_parquet(DATOS / "oof" / carpeta / f"{nombre}.parquet")
        curva = pl.curva_evento(o["SSD_KEY"], o["OBSERVATION_DATE"], o["DAYS_TO_FAILURE"], o["score"].to_numpy())
        presup = pl.presupuestos_por_k(curva, pl.ssd_meses(o["SSD_KEY"], o["OBSERVATION_DATE"]))
        for p, g in o.groupby("pliegue", sort=True):
            c = pl.costo_con_presupuesto(g["SSD_KEY"], g["OBSERVATION_DATE"], g["DAYS_TO_FAILURE"],
                                         g["score"].to_numpy(), presup)
            c.insert(0, "pliegue", int(p))
            c.insert(0, "corrida", nombre)
            filas.append(c[["corrida", "pliegue", "k", "alertas_por_1000_cv", "alertas", "aciertos", "eventos",
                            "costo", "costo_sin_modelo"]])
        print(f"{nombre}: listo", flush=True)

detalle = pd.concat(filas, ignore_index=True)
detalle["ahorro_vs_sin_modelo"] = detalle["costo_sin_modelo"] - detalle["costo"]
detalle.to_csv(RAIZ / "docs" / "costo_por_pliegue.csv", index=False)

resumen = (detalle.groupby(["corrida", "k"])
           .agg(costo_media=("costo", "mean"), costo_std=("costo", lambda s: s.std(ddof=1)),
                costo_sin_modelo_media=("costo_sin_modelo", "mean"),
                ahorro_media=("ahorro_vs_sin_modelo", "mean"),
                ahorro_std=("ahorro_vs_sin_modelo", lambda s: s.std(ddof=1)),
                alertas_por_1000_cv=("alertas_por_1000_cv", "first"))
           .reset_index())
resumen.to_csv(RAIZ / "docs" / "costo_cv_resumen.csv", index=False)

pd.set_option("display.width", 200)
for k in (10, 20, 30, 50):
    print(f"\nk = {k}")
    print(resumen[resumen["k"] == k].sort_values("costo_media").round(3).to_string(index=False))
