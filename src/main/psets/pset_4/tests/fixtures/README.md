# Artefactos offline

champion/: modelo real v5 exportado con mlflow.sklearn.save_model y code_paths.
champion_signature.json: firma real de 419 columnas.
prediction_regression.json: ejemplos guardados y scores de referencia de ese artefacto; atol 1e-6, sin labels.

El baseline real está en src/res/models/fallback y se incluye en la imagen API.
No se necesita MLflow ni Snowflake durante pytest. Falta muestra etiquetada con historiales SSD para reproducir la métrica por evento. La regresión de scores no cubre ese requisito.

## Historial etiquetado fijo

labeled_histories.parquet: 662 filas, 32 SSDs (16 por estrato de evento), todas sus observaciones elegibles de noviembre 2019. Las 419 features respetan tipos float32 y edad calculada antes del filtro temporal.
labeled_extraction.sql: selección determinista desde OBT_MC1_RN; no LIMIT de filas individuales.
labeled_reference.json: hash SHA-256, query ID, versión/run original, métrica propia y run de validación MLflow.

PR-AUC por evento del fixture: 0.20944940476190477, tolerancias atol=rtol=1e-6 por diferencias CPU/GPU float32. El fixture es estratificado para regresión y no estima desempeño poblacional ni sustituye el test completo. Esta sección resuelve la falta de etiquetas indicada anteriormente.
