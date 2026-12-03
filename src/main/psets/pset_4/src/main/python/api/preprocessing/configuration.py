COLUMNAS_META = ("SSD_KEY", "OBSERVATION_DATE", "DAYS_TO_FAILURE", "TARGET_30D")
# Fuga si entran como feature: describen el futuro del disco o son identificadores.
COLUMNAS_PROHIBIDAS = frozenset({
    "FIRST_FAILURE_DATE", "LAST_SEEN_DATE", "DAYS_TO_FAILURE", "LABEL_STATUS", "TARGET_30D",
    "SMART_DAILY_KEY", "SSD_KEY", "DISK_ID", "MODEL_CODE", "OBSERVATION_DATE_KEY", "OBSERVATION_DATE",
})

PATRON_VALOR_DIA = r"^[RN]_\d+$"  # valor del día, sin ventanas: baseline "sin features temporales"
# Atributos SMART de error/desgaste presentes en MC1. La EDA (01_eda) confirma cuáles separan.
# Atributos de desgaste/errores. Sin 196 ni 170: en la EDA (01) son copias exactas de 5 (Spearman = 1)
# y se contarían dos veces. 206 es copia de 171 y tampoco se incluye.
ATRIBUTOS_CRITICOS_DEFECTO = (5, 171, 172, 183, 184, 187, 197, 198, 199)
FEATURE_DEGRADACION = "N_CRITICAL_DEGRADING_30D"
