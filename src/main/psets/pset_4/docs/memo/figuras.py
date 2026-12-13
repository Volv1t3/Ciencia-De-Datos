"""Genera las figuras del documento técnico del PSet 4 desde la evidencia versionada.

Uso, desde pset_4/:  python3 docs/memo/figuras.py
Escribe en docs/memo/figuras/. No consulta Snowflake, MLflow ni Kestra.
"""
import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402

RAIZ = Path(__file__).resolve().parents[2]
EVID = RAIZ / "docs/evidencia"
SALIDA = Path(__file__).resolve().parent / "figuras"
SALIDA.mkdir(exist_ok=True)
sys.path.insert(0, str(RAIZ / "src/main/python"))

AZUL, NARANJA, GRIS, ROJO = "#1a3a6b", "#c46a2b", "#6b6b6b", "#b22222"
plt.rcParams.update({"font.size": 9, "axes.spines.top": False, "axes.spines.right": False})


def negocio():
    """Costo a k=20 lote por lote (cohorte de 2.048 SSD) con el reentrenamiento marcado."""
    from retraining.negocio import offline_report

    archivo = json.loads((EVID / "simulacion_2048ssd_live.json").read_text())
    filas = offline_report(archivo, "drift", 20)["rows"]
    lotes = [f["batch_id"] for f in filas]
    fig, (a, b) = plt.subplots(1, 2, figsize=(9.2, 2.9), sharey=True)
    for eje, sufijo, titulo in ((a, "acum", "Prefijo maduro acumulado"), (b, "lote", "Incremento de cada lote")):
        eje.plot(lotes, [f[f"modelo_{sufijo}"] for f in filas], "o-", color=AZUL, label="Champion v5 servido")
        eje.plot(lotes, [f[f"sin_actuar_{sufijo}"] for f in filas], "s--", color=GRIS, ms=4, label="No actuar")
        eje.axvline(5, color=NARANJA, ls=":", lw=1.4)
        eje.set_title(titulo)
        eje.set_xlabel("Lote de noviembre de 2019")
        eje.set_xticks(lotes)
        eje.grid(axis="y", alpha=0.3)
    a.set_ylabel("Costo por 1.000 SSD-mes (k = 20)")
    a.annotate("Reentrenamiento evaluado\nen el lote 5: v7 rechazado,\nsigue v5", xy=(5, 400), xytext=(5.3, 470),
               color=NARANJA, fontsize=8)
    a.legend(loc="lower left", frameon=False)
    fig.tight_layout()
    fig.savefig(SALIDA / "negocio_lotes.png", dpi=200)
    plt.close(fig)


def monitoreo():
    """Alertas por lote y PSI de edad usado para decidir, clean frente a alterado."""
    psi = json.loads((EVID / "psi_live.json").read_text())["summary"]
    por = {(r["scenario"], r["batch_id"]): r for r in psi}
    lotes = list(range(1, 9))
    fig, (a, b) = plt.subplots(1, 2, figsize=(9.2, 2.9))
    ancho = 0.38
    a.bar([x - ancho / 2 for x in lotes], [por["clean", x]["high"] for x in lotes], ancho, color=AZUL, label="Clean")
    a.bar([x + ancho / 2 for x in lotes], [por["drift", x]["high"] for x in lotes], ancho, color=NARANJA,
          label="Alterado")
    a.set_title("Features con PSI > 0,25 (alerta alta)")
    a.set_xlabel("Lote")
    a.set_xticks(lotes)
    a.legend(frameon=False)
    a.grid(axis="y", alpha=0.3)
    b.bar([x - ancho / 2 for x in lotes], [por["clean", x]["decision_age_psi"] for x in lotes], ancho, color=AZUL,
          label="Clean")
    b.bar([x + ancho / 2 for x in lotes], [por["drift", x]["decision_age_psi"] for x in lotes], ancho,
          color=NARANJA, label="Alterado (+365 días en el lote 5)")
    b.axhline(0.25, color=ROJO, ls="--", lw=1, label="Alerta 0,25")
    b.axhline(0.10, color=GRIS, ls=":", lw=1, label="Advertencia 0,10")
    b.set_title("Edad: PSI ajustado por calendario (decide la alerta)")
    b.set_xlabel("Lote")
    b.set_xticks(lotes)
    b.legend(frameon=False, fontsize=7)
    b.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(SALIDA / "monitoreo_lotes.png", dpi=200)
    plt.close(fig)


def arquitectura():
    """Diagrama del proyecto completo sobre una grilla fija (filas: datos, modelo, servicio, operación)."""
    from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

    fig, ax = plt.subplots(figsize=(9.6, 6.0))
    ax.set_xlim(-0.2, 15.2)
    ax.set_ylim(-1.2, 9.4)
    ax.axis("off")
    W, H = 3.0, 1.25
    X = [1.6, 5.4, 9.2, 13.0]
    Y = [8.0, 5.6, 3.2, 0.8]
    cajas = {}

    def caja(clave, col, fila, texto, color="#f4f6fa"):
        x, y = X[col], Y[fila]
        ax.add_patch(FancyBboxPatch((x - W / 2, y - H / 2), W, H, boxstyle="round,pad=0.02,rounding_size=0.18",
                                    fc=color, ec=AZUL, lw=1.1))
        ax.text(x, y, texto, ha="center", va="center", fontsize=8.2)
        cajas[clave] = (x, y)

    def flecha(a, b, texto="", estilo="-", rad=0.0, lado="a", dx=0.0, dy=0.0):
        (x1, y1), (x2, y2) = cajas[a], cajas[b]
        if abs(y1 - y2) < 0.01:
            p1, p2 = (x1 + np.sign(x2 - x1) * W / 2, y1), (x2 - np.sign(x2 - x1) * W / 2, y2)
        else:
            p1, p2 = (x1, y1 - np.sign(y1 - y2) * H / 2), (x2, y2 + np.sign(y1 - y2) * H / 2)
        if lado == "b":
            p1, p2 = (x1 - np.sign(x1 - x2) * W / 2, y1), (x2, y2 + np.sign(y1 - y2) * H / 2)
        ax.add_patch(FancyArrowPatch(p1, p2, arrowstyle="-|>", mutation_scale=10, color="#444444", lw=1.0,
                                     ls=estilo, connectionstyle=f"arc3,rad={rad}"))
        if texto:
            ax.text((p1[0] + p2[0]) / 2 + dx, (p1[1] + p2[1]) / 2 + dy, texto, fontsize=7, ha="center",
                    va="center", color="#333333", bbox=dict(fc="white", ec="none", pad=0.6))

    for fila, titulo in enumerate(["1 · Datos: Kestra datos_end_to_end · Snowflake", "2 · Modelo: H200 y registro",
                                   "3 · Servicio y simulación (Docker Compose)",
                                   "4 · Monitoreo, alertas y reentrenamiento"]):
        ax.add_patch(FancyBboxPatch((-0.05, Y[fila] - 1.0), 15.1, 2.0, boxstyle="round,pad=0,rounding_size=0.2",
                                    fc="none", ec="#a9b3c4", lw=0.8, ls="--"))
        ax.text(0.05, Y[fila] + 0.82, titulo, fontsize=7.5, color="#55617a", va="center")

    caja("zip", 0, 0, "ZIP Tianchi\nSMART 2018–2019", "#ffffff")
    caja("bronze", 1, 0, "Bronze\nKestra · MERGE idempotente")
    caja("dbt", 2, 0, "Silver → Gold\ndbt · star schema")
    caja("obt", 3, 0, "OBT_MC1_RN\nSpark (Snowpark Connect)")
    caja("gh", 0, 1, "GitHub Actions\nCI pytest → CD GHCR", "#ffffff")
    caja("mlflow", 1, 1, "MLflow Registry\n@champion v5 · @challenger")
    caja("train", 2, 1, "Entrenamiento GPU\nsrc/pipeline.py")
    caja("snap", 3, 1, "Snapshot Parquet\n+ manifiesto SHA-256")
    caja("lotes", 0, 2, "produccion_lotes\n8 lotes · lote 5 alterado")
    caja("api", 1, 2, "API FastAPI\n/predecir · /modelo · /salud\nrespaldo: dummy PSet 3", "#e3ecf8")
    caja("outbox", 2, 2, "JSONL durable\n→ predicciones_replay")
    caja("sf", 3, 2, "Snowflake PSET4\nPREDICCIONES\nCLASIFICACIONES · MONITOREO", "#ffffff")
    caja("graf", 0, 3, "Prometheus + Grafana\n21 paneles por lote")
    caja("retrain", 2, 3, "reentrenamiento\ngate económico\npausa humana 24 h", "#fbe9dc")
    caja("monit", 3, 3, "monitoreo\nPSI · KS · costo por lote")

    flecha("zip", "bronze")
    flecha("bronze", "dbt")
    flecha("dbt", "obt")
    flecha("obt", "snap", "extracción", dx=0.55)
    flecha("snap", "train")
    flecha("train", "mlflow")
    flecha("mlflow", "api", "alias @champion\nrecarga cada 60 s", dx=0.85)
    flecha("gh", "api", "imagen por SHA", estilo=":", lado="b", dx=-0.2)
    flecha("lotes", "api")
    flecha("api", "outbox")
    flecha("outbox", "sf")
    flecha("sf", "monit", "MERGE por lote", dx=0.75)
    flecha("monit", "retrain", "alerta /\ncalendario", estilo="--", dy=0.45)
    pasillo = X[1] + W / 2 + 0.4
    ruta = [(X[2] - W / 2, Y[3] + 0.2), (pasillo, Y[3] + 0.2), (pasillo, Y[1] - H / 2 - 0.35),
            (X[2] - 1.0, Y[1] - H / 2 - 0.35)]
    ax.plot([q[0] for q in ruta], [q[1] for q in ruta], ls="--", color=NARANJA, lw=1.1)
    ax.add_patch(FancyArrowPatch(ruta[-1], (X[2] - 1.0, Y[1] - H / 2), arrowstyle="-|>", mutation_scale=10,
                                 color=NARANJA, lw=1.1, ls="--"))
    ax.text(pasillo - 0.12, Y[2] - 1.0, "SSH: reentrena en el H200.\nEl dictamen humano\nmueve @champion", fontsize=7,
            ha="right", va="center", color=NARANJA, bbox=dict(fc="white", ec="none", pad=0.6))
    flecha("api", "graf", "/metrics", dx=-0.3)
    ax.add_patch(FancyArrowPatch((X[3], Y[3] - H / 2), (X[0], Y[3] - H / 2), arrowstyle="-|>", mutation_scale=10,
                                 color="#444444", lw=1.0, connectionstyle="arc3,rad=-0.12"))
    ax.text(X[1] + 1.9, Y[3] - 1.12, "exportador de MONITOREO → Prometheus", fontsize=7, ha="center", color="#333333",
            bbox=dict(fc="white", ec="none", pad=0.4))
    fig.tight_layout(pad=0.2)
    fig.savefig(SALIDA / "arquitectura.png", dpi=220)
    plt.close(fig)


def modelo_dimensional():
    """Star schema Gold de dbt: dos dimensiones conformadas y cuatro hechos (ALL y MC1)."""
    from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

    fig, ax = plt.subplots(figsize=(9.6, 6.4))
    ax.set_xlim(0, 16)
    ax.set_ylim(0, 10.7)
    ax.axis("off")
    tablas = {}

    def tabla(clave, x, y, W, titulo, grano, columnas, color="#f4f6fa"):
        alto = 0.55 + 0.32 * len(columnas) + 0.5
        ax.add_patch(FancyBboxPatch((x - W / 2, y - alto / 2), W, alto, boxstyle="round,pad=0.02,rounding_size=0.12",
                                    fc=color, ec=AZUL, lw=1.1))
        tope = y + alto / 2
        ax.add_patch(FancyBboxPatch((x - W / 2, tope - 0.5), W, 0.5, boxstyle="round,pad=0.02,rounding_size=0.12",
                                    fc=AZUL, ec=AZUL, lw=1.1))
        ax.text(x, tope - 0.25, titulo, ha="center", va="center", fontsize=8, color="white", weight="bold")
        for i, (nombre, rol) in enumerate(columnas):
            yy = tope - 0.78 - 0.32 * i
            ax.text(x - W / 2 + 0.15, yy, nombre, fontsize=6.9, va="center", family="DejaVu Sans Mono")
            if rol:
                ax.text(x + W / 2 - 0.15, yy, rol, fontsize=6.6, va="center", ha="right",
                        color=NARANJA if rol == "FK" else ROJO if rol == "PK" else GRIS)
        ax.text(x, y - alto / 2 + 0.24, grano, ha="center", va="center", fontsize=6.5, color=GRIS, style="italic")
        tablas[clave] = (x, y, alto)

    diario = [("smart_daily_key", "PK"), ("ssd_key", "FK"), ("observation_date_key", "FK"), ("observation_date", "")]
    falla = [("failure_event_key", "PK"), ("ssd_key", "FK"), ("failure_date_key", "FK"), ("failure_date", ""),
             ("failure_at · failure_count", "")]
    tabla("ssd", 8.0, 9.0, 4.4, "DIM_SSD", "una fila por (DISK_ID, MODEL_CODE)",
          [("ssd_key = SHA-256(disk_id|model_code)", "PK"), ("disk_id", "UK"), ("model_code", "UK")], "#e3ecf8")
    for clave, x, titulo, grano, columnas, color in (
            ("d_all", 2.0, "FCT_SMART_DAILY_ALL", "SSD y día · 68 medidas", diario, "#f4f6fa"),
            ("d_mc1", 6.0, "FCT_SMART_DAILY_MC1", "SSD MC1 y día · 44 medidas", diario, "#f4f6fa"),
            ("f_all", 10.0, "FCT_FAILURE_EVENT_ALL", "un evento de falla", falla, "#fbe9dc"),
            ("f_mc1", 14.0, "FCT_FAILURE_EVENT_MC1", "un evento de falla MC1", falla, "#fbe9dc")):
        tabla(clave, x, 5.55, 3.75, titulo, grano, columnas, color)
    tabla("fecha", 8.0, 1.75, 4.4, "DIM_DATE", "un día del calendario, sin huecos",
          [("date_key", "PK"), ("full_date", "UK"), ("year · quarter · month", ""),
           ("week_of_year · day_of_month", ""), ("day_of_week · is_weekend", "")], "#e3ecf8")

    _, ys, hs = tablas["ssd"]
    _, yd, hd = tablas["fecha"]
    for hecho in ("d_all", "d_mc1", "f_all", "f_mc1"):
        xh, yh, alto = tablas[hecho]
        for destino in ((8.0 + (xh - 8.0) * 0.22, ys - hs / 2), (8.0 + (xh - 8.0) * 0.22, yd + hd / 2)):
            origen = (xh, yh + alto / 2) if destino[1] > yh else (xh, yh - alto / 2)
            ax.add_patch(FancyArrowPatch(origen, destino, arrowstyle="-|>", mutation_scale=9, color="#444444",
                                         lw=0.9))
    ax.text(8.0, 10.5, "Gold (dbt): tablas físicas en Snowflake. La OBT_MC1_RN se construye desde los hechos MC1",
            ha="center", fontsize=7.6, color="#55617a")
    ax.text(15.9, 0.1, "ssd_key → DIM_SSD · *_date_key → DIM_DATE", ha="right", fontsize=6.5, color=GRIS)
    fig.tight_layout(pad=0.2)
    fig.savefig(RAIZ / "docs/modelo_dimensional.png", dpi=200)
    plt.close(fig)

if __name__ == "__main__":
    arquitectura()
    modelo_dimensional()
    monitoreo()
    negocio()
    print("OK:", ", ".join(sorted(p.name for p in SALIDA.glob("*.png"))))
