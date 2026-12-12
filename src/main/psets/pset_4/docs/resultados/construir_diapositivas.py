"""Construye las dos diapositivas de resultados (Semana 14, Sesión 2).

    python docs/resultados/construir_diapositivas.py

Escribe docs/resultados_tecnico.pdf y docs/resultados_ejecutivo.pdf. Los
números salen de la evidencia del PSet 4 (etica_y_negocio.md,
monitoreo.md, reentrenamiento.md y 02_contrato_modelo.md); si cambian
allí, se cambian aquí y se vuelve a correr.
"""

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

DOCS = Path(__file__).resolve().parent.parent
TINTA = "#1f2328"
GRIS = "#8c959f"
ACENTO = "#0b6bcb"
ALERTA = "#c4472b"

# Prueba completa de noviembre de 2019, k=20, costo por 1.000 SSD-mes.
COSTOS = {"Modelo (XGBoost v5)": 135.58, "Regla R_198": 138.26, "No actuar": 139.30}
PRECISION = 11.86   # % de alertas que anticipan una falla
RECALL = 4.24       # % de fallas anticipadas


def lienzo(titulo):
    figura = plt.figure(figsize=(13.333, 7.5))
    figura.patch.set_facecolor("white")
    figura.text(0.05, 0.90, titulo, fontsize=24, fontweight="bold", color=TINTA, va="top", wrap=True)
    return figura


def lineas(figura, textos, x=0.05, y=0.30, ancho=0.9):
    for i, texto in enumerate(textos):
        figura.text(x, y - i * 0.06, "• " + texto, fontsize=14, color=TINTA, va="top", wrap=True)


def tecnico():
    figura = lienzo("El XGBoost ahorra 2,7 % frente a no actuar a k=20,\ny la deriva de edad se detecta con PSI residual")
    eje = figura.add_axes([0.20, 0.40, 0.38, 0.38])
    nombres = list(COSTOS)
    valores = list(COSTOS.values())
    barras = eje.barh(nombres, valores, color=[ACENTO, GRIS, GRIS])
    for barra, valor in zip(barras, valores):
        eje.text(valor + 0.1, barra.get_y() + barra.get_height() / 2, f"{valor:.2f}", va="center", fontsize=12)
    eje.set_xlim(130, 141)
    eje.invert_yaxis()
    eje.set_xlabel("Costo por 1.000 SSD-mes (C_FP=1, C_FN=20), test nov. 2019", fontsize=11)
    for lado in ["top", "right"]:
        eje.spines[lado].set_visible(False)

    figura.text(0.63, 0.78, "Monitoreo (8 lotes, 2.048 SSD)", fontsize=14, fontweight="bold", color=TINTA, va="top")
    figura.text(0.63, 0.72,
                "PSI residual de edad, lote 5:\n"
                "  normal 0,010–0,048 · clean 0,063\n"
                "  edad +365 días 0,685 (umbral 0,25)\n\n"
                "Reentrenamiento v7 (lote 5, 508 eventos):\n"
                "  mejora 9,10 < margen 64,48 → no se promueve",
                fontsize=12, color=TINTA, va="top", family="monospace")

    lineas(figura, [
        "Modelo: XGBoost (champion v5) contra la regla R_198 y no actuar; selección por PR-AUC por evento, operación F0.5.",
        "Validación: CV temporal de 4 pliegues ene-2018–sep-2019, embargo octubre, test noviembre; PR-AUC por evento 0,0194.",
        "Monitoreo: solo la edad tiene umbral PSI validado; recall por evento 4,24 % y precisión 11,86 % en noviembre.",
        "Limitación: un solo modelo de SSD (MC1), costos relativos supuestos y 418 features con umbral PSI sin calibrar.",
    ])
    figura.savefig(DOCS / "resultados_tecnico.pdf")
    plt.close(figura)


def ejecutivo():
    figura = lienzo("El sistema sirve para decidir qué discos revisar primero,\nno para programar migraciones: anticipa 4 de cada 100 fallas")
    eje = figura.add_axes([0.22, 0.42, 0.42, 0.34])
    filas = ["De cada 100 fallas,\nse anticipan", "De cada 100 alertas,\nterminan en falla"]
    valores = [RECALL, PRECISION]
    eje.barh(filas, [100, 100], color="#eaeef2")
    barras = eje.barh(filas, valores, color=[ALERTA, ACENTO])
    for barra, valor in zip(barras, valores):
        eje.text(valor + 1.5, barra.get_y() + barra.get_height() / 2, f"{round(valor)}", va="center",
                 fontsize=22, fontweight="bold", color=TINTA)
    eje.set_xlim(0, 100)
    eje.invert_yaxis()
    eje.set_xticks([])
    eje.tick_params(axis="y", labelsize=14, length=0)
    for lado in ["top", "right", "bottom", "left"]:
        eje.spines[lado].set_visible(False)

    figura.text(0.68, 0.74, "2,7 %", fontsize=44, fontweight="bold", color=ACENTO, va="top")
    figura.text(0.68, 0.62, "menos costo que no hacer nada,\nsi una falla no anticipada cuesta\n20 veces una revisión inútil",
                fontsize=13, color=TINTA, va="top")

    lineas(figura, [
        "Qué pasó: en noviembre de 2019 el sistema marcó pocos discos y acertó en 12 de cada 100 alertas.",
        "Qué recomendamos: usar cada alerta como un ticket de revisión de SRE, nunca como orden de migrar.",
        "Qué necesitamos: que SRE confirme cuánto cuesta una falla no anticipada y apruebe un piloto revisado.",
        "Qué no hace: no detecta la mayoría de las fallas ni reemplaza el monitoreo actual de los discos.",
    ])
    figura.savefig(DOCS / "resultados_ejecutivo.pdf")
    plt.close(figura)


if __name__ == "__main__":
    tecnico()
    ejecutivo()
    print("Escritos:", DOCS / "resultados_tecnico.pdf", DOCS / "resultados_ejecutivo.pdf")
