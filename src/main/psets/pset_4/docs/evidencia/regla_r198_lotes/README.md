# Regla R_198 lote por lote (§9)

Línea base de negocio sobre la misma simulación que el champion (`nov2019_2048ssd_20261202`, escenario drift, k = 20).
Reproduce el modo live de `retraining/negocio.py` (`evaluate_rule` + `business_table`) fuera de Kestra, porque el bundle
`regla_R_198` nunca se instaló y la tabla original se generó con `--evidence` (sin regla).

1. `cohorte.py`: la consulta de cohorte de `simulacion/queries.py` en Snowflake (2.048 SSD por `SHA2(SSD_KEY)`). Lote 1 = 7.431 filas, igual que `expected_rows`.
2. `regla_lotes.py`: ajusta `ReglaUmbralSMART('R_198')` como `respaldo.export_rule` (15 % de discos de 2018-01-03 a `FIN_ENTRENAMIENTO`, semilla 42) con la caché del PSet 3, fija el umbral con `umbral_para_presupuesto` (presupuesto de CV 3,4608 alertas por 1.000 SSD-mes, sin etiquetas) y calcula `metricas_evento` por prefijo maduro.
3. `resultado.json`: salida. La validación compara las filas etiquetadas por lote con las del modelo: coinciden en los 8 lotes, y los eventos también (8, 8, 8, 8, 8, 8, 10, 10).

**Resultado.** Con su presupuesto, la regla no emite alertas: solo 7 discos tienen `R_198 > 0` en noviembre y empatan en el mismo puntaje, así que ningún umbral cabe en ≈ 5,5 alertas. `budget_threshold` del repo cae a τ = 1,0, con el mismo efecto. Su costo por lote es igual al de no actuar. Sensibilidad (no es la política): alertando a esos 7 discos acierta 1 de 10 eventos y cuesta 116,15 por 1.000 SSD-mes al lote 8.

Rutas del H200 (`/home/fteran/pset3_datos/cache_R`, worktree de `master`); las credenciales se leen del `.env` local, nunca del repo.
