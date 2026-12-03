"""Figura del memo (sección 7): ahorro por 1.000 SSD-mes frente a no alertar nunca, según k.

Solo lee `docs/costo_por_k.csv` (lo escribe el notebook 05). No carga datos, no entrena y no toca la prueba:

    python scripts/figura_ahorro.py      # -> docs/figuras/05_ahorro_vs_k.png
"""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

DOCS = Path(__file__).resolve().parents[1] / "docs"
ROLES = ["champion", "challenger", "regla"]


def ahorro_por_k(ruta=DOCS / "costo_por_k.csv"):
    """Ahorro de cada opción frente a "no alertar nunca" (positivo = más barato que no tener modelo)."""
    tabla = pd.read_csv(ruta, header=[0, 1], index_col=0)
    tabla.index = tabla.index.astype(float)
    k0 = tabla.index[0]
    sin_alertas = [(rol, "alertas") for rol in ROLES]
    if not (tabla.loc[k0, sin_alertas] == 0).all():
        raise ValueError(f"Con k = {k0} se esperaba que nadie alertara: no se puede derivar el costo sin modelo")
    # Si nadie alerta, el costo es k * (fallas por 1.000 SSD-mes): de ahí sale el costo sin modelo para todo k.
    sin_modelo = tabla[("regla", "costo")].loc[k0] / k0 * tabla.index
    return pd.DataFrame({rol: sin_modelo - tabla[(rol, "costo")] for rol in ROLES}, index=tabla.index)


def main():
    ahorro = ahorro_por_k()
    mejor = ahorro.idxmax(axis=1).where(ahorro.max(axis=1) > 1e-9, "nadie")
    k_champion = mejor.index[mejor == "champion"]

    fig, ax = plt.subplots(figsize=(9, 4))
    for rol in ROLES:
        ax.plot(ahorro.index, ahorro[rol], lw=2, label=rol)
    ax.axhline(0, color="k", ls=":", lw=1, label="sin modelo (no alertar nunca)")
    if len(k_champion):
        ax.axvspan(k_champion.min(), k_champion.max(), alpha=0.08)
        ax.annotate("gana el champion", (k_champion.to_numpy().mean(), 0.93), xycoords=("data", "axes fraction"),
                    ha="center", fontsize=9)
    ax.set_xlabel("k = costo de una falla no anticipada / costo de una falsa alarma")
    ax.set_ylabel("ahorro por 1.000 SSD-mes (prueba)")
    ax.set_title("Ahorro frente a no alertar, con el presupuesto de alertas elegido en la CV")
    ax.grid(alpha=0.3)
    ax.legend(loc="upper left")
    fig.tight_layout()
    salida = DOCS / "figuras" / "05_ahorro_vs_k.png"
    fig.savefig(salida, dpi=150)
    print(f"OK: {salida}")
    cambios = mejor[mejor != mejor.shift()]
    print("Opción más barata según k:", {float(k): rol for k, rol in cambios.items()})
    print(ahorro.loc[[9, 10, 11, 12, 20, 26, 27, 50]].round(2).to_string())


if __name__ == "__main__":
    main()
