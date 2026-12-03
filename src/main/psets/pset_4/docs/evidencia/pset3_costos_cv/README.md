# Evidencia CV económica recibida

Fuente: commit `37d69c69ea11d583d63817835d768b6d70ef657e` de `Volv1t3/Ciencia-De-Datos`, merge de `feat/pset3-costo-por-pliegue`. Se obtuvo mediante fetch del commit y lectura de blobs, sin merge ni cambio de rama, para preservar el trabajo local.

- `costo_por_pliegue.csv`: 2200 filas = 11 modelos × 4 folds × 50 valores de k.
- `costo_cv_resumen.csv`: 550 filas = 11 modelos × 50 valores de k.
- `validation.json`: hashes SHA-256 y resultado de validación, incluida referencia del champion por nombre.

Para cada grupo modelo/k se verificaron cuatro folds únicos, media y std muestral (`ddof=1`) de costo y ahorro, y la fórmula `1000 * (FP + k*FN) / SSD-mes`. La exposición se recupera de `costo_sin_modelo=1000*k*eventos/exposicion`, porque el CSV no la incluye directamente. Todos los grupos reproducen los valores con tolerancia absoluta y relativa 1e-8.

El script generador del commit lee los OOF de `/datos/oof/03` y `/datos/oof/04`. Selecciona el presupuesto por k sobre OOF agrupado y evalúa ese presupuesto en cada fold buscando el umbral sin labels. Esa política **no es** el umbral fijo de serving actual. Por tanto estos costos no se comparan automáticamente con costos del replay ni se usan como std de PR-AUC.

Los CSV no contienen SSD_KEY, OBSERVATION_DATE, score, TARGET_30D ni DAYS_TO_FAILURE. Tampoco tienen run ID. Proporcionan la variación económica de CV, pero no permiten reconstruir ventanas cronológicas de PR-AUC ni confirmar formalmente el vínculo con un run sin el JSON compañero. No son OOF por observación. El loader admite CSV cuando sí contiene las seis columnas reales del OOF, de modo que no es necesario recibir Parquet si se dispone de esa exportación.

La referencia económica se expone en MONITOREO y Grafana como contexto histórico con `business_cv_comparable=false`. Ver `../ventanas_cv_comparables.md` para la importación de OOF y sus restricciones. No se activó promoción ni se fijó k automáticamente.
