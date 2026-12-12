# Notebooks operacionales

`06_simulacion_produccion.ipynb` prepara ocho lotes cronológicos y escenarios clean/drift mediante Spark y Snowflake. Incluye salidas de una ejecución acotada con dos SSD y el champion versión 5. Comparte calendario, consulta y constantes con `simulacion/`. El montaje Compose lo expone en `/opt/spark/notebooks/production`.

Los artefactos Parquet se escriben en `src/res/operational/simulations/notebook_drift_preview`, excluidos de Git. El notebook no consulta targets. Kestra realiza la puntuación auditada y la evaluación después de 30 días simulados. Ver `docs/evidencia/simulacion_produccion.md`.

`07_analisis_monitoreo.ipynb` contrasta controles pareados con los 16 reportes del replay de 2048 SSD. Conserva salidas ejecutadas y demuestra que todos los lotes clean alertan, que la alteración de edad no agrega nuevas features alertadas y que un único umbral global no separa ambos escenarios. Ver `docs/evidencia/monitoreo.md`. Los seis notebooks históricos permanecen en `../python/training/notebooks` para conservar sus imports y `../docs`.

`08_resultado_negocio.ipynb` compara costo incremental y acumulado de la simulación con no actuar y la regla R_198. Consume el reporte vivo cuando está disponible. Conserva el análisis de noviembre completo del PSet 3.
