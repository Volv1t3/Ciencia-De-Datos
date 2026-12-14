# Evidencia y entrega final

Hay evidencia de simulación, registro, rollback y monitoreo en `docs/evidencia/`, más el ciclo sintético de reentrenamiento, fixture de edad y notebook 08 ejecutado. El ciclo live, la publicación GHCR y los CSV de corridas se completan siguiendo [el runbook](evidencia/reentrenamiento.md). El inventario actualizado de faltantes está en [05_pendientes.md](05_pendientes.md).

## Exportaciones y archivos

- `docs/corridas.csv`: mlflow.search_runs, todas las fases incluidas las nuevas. **Exportado** el 13-12-2026 del MLflow del H200 (193 corridas: 172 tuning, 11 candidato, 6 final, 3 baseline, 1 reentrenamiento).
- `docs/reentrenamientos.csv`: filtro fase=reentrenamiento. **Exportado** (1 corrida, `b4eccefc3fd8439cb1f98b3711446e64`).
- [predicciones.csv.gz](predicciones.csv.gz), [monitoreo.csv](monitoreo.csv) y [alertas.csv](alertas.csv): exportaciones de Snowflake de la simulación `nov2019_2048ssd_20261202`. Solo las predicciones se entregan comprimidas. Desde la carpeta del PSet 4, ejecute `gzip -dk docs/predicciones.csv.gz` para recuperar el CSV.

Todas salen de [scripts/exportar_evidencia.py](../scripts/exportar_evidencia.py), sin datos generados. Desde `src/main/psets/pset_4`, con `PYTHONPATH=src/main/python` y las variables `SNOWFLAKE_*` del `.env`:

```bash
# corridas.csv y reentrenamientos.csv (misma lógica que `python -m retraining.reentrenar export`)
MLFLOW_TRACKING_URI=http://172.28.230.10:5050 python scripts/exportar_evidencia.py mlflow

# predicciones.csv (AUDITORIA_CLASIFICACIONES), monitoreo.csv y alertas.csv (MONITOREO.REPORT:alerts)
python scripts/exportar_evidencia.py snowflake --simulation-id nov2019_2048ssd_20261202

# alternativa para alertas.csv sin Snowflake: informes del store del worker
python scripts/exportar_evidencia.py alertas-store --store src/res/operational/simulations/nov2019_2048ssd_20261202
```

`alertas.csv` tiene una fila por alerta activa: lote, escenario, métrica, feature, valor, umbral, severidad, receptor y acción. `docs/evidencia/alert_lifecycle_live.json` no basta para derivarlo: solo guarda conteos (32 alertas activas por escenario en el lote 1, 1114 identidades en el ledger), no el detalle de cada alerta. Sirve como control: el CSV debe dar 32 filas para cada escenario del lote 1.
- `docs/arquitectura.png`, `modelo_dimensional.png`: diagramas finales. **Hechos** el 13-12-2026 con `python docs/memo/figuras.py` (la arquitectura es la misma figura del memo; el modelo dimensional sale de los modelos Gold de dbt).
- `docs/evidencia/`: CI verde/publicación, rollback, aprobación/rechazo, fallback, deriva y efectos de retrain.
- `docs/historial/`: memos PSet 1–3 presentes; pitch PSet 1 pendiente de localizar.
- `docs/cambios.md`: observaciones docentes, corrección, archivo y validación; faltan comentarios docentes originales.

## Documento técnico

`PSet4_memo_<apellido_1>_<apellido_2>.pdf`, hasta 12 páginas sin anexos:
1. Formulación final: problema, unidad, target, horizonte, métricas, baseline, umbral y juicio humano.
2. Arquitectura completa y flujo.
3. Datos: ingesta/retries/backfill, calidad medida, capas, star schema/grano, OBT/joins, batch/streaming.
4. Modelado: EDA, features/no-fuga, validación, baselines/candidatos, tuning, run/version.
5. Despliegue: patrón, request/response, tests, límites CI, captura CI e imagen publicada.
6. Versionado/retrain/CD: reglas, ventana, rollback, ciclo deriva, aprobación humana.
7. Simulación/monitoreo: lotes, alteración exacta, alertas, gráficos y diagnóstico.
8. Ética: subgrupos, costos del error, retirada, fallback.
9. Negocio: costo por lote vs regla/no actuar, tabla/gráfico con retrains, respuesta honesta sobre valor.
10. Limitaciones y próximos pasos.

Anexos: memos 1–3 y cambios. Incluir enlace al video.

## Presentación y demo

`PSet4_presentacion_<apellido_1>_<apellido_2>.pdf`, 10–12 diapositivas:
problema/patrocinador, decisión inicial, datos, arquitectura simple (un diagrama), cambio operativo,
valor medido, comparación baseline, monitoreo/riesgos, supervisión, recomendación y recursos.
Toda métrica técnica debe explicar su consecuencia de negocio; detalles en anexos.
Actualizar cifras del pitch PSet 1 con resultados de simulación.

Video <=7 minutos: Compose; ingesta→dbt→Spark→OBT; predicción válida y 422; rollback;
lote alterado→alerta; reentrenamiento→pausa→decisión/cambio; interruptor fallback.
Si challenger no mejora, documentar rechazo; no forzar resultados para la demo.

Antes de entregar: Restart/Run All de cada notebook y guardar salidas, ejecutar CI, comprobar linaje predicción→modelo→run→snapshot→OBT→Gold.

## Rúbrica

| Criterio | Peso |
|---|---:|
| Patrón y API | 15% |
| Pruebas y CI/CD | 10% |
| Reentrenamiento, promoción y rollback | 10% |
| Simulación y métricas | 10% |
| Deriva y alertas | 10% |
| Ética, retirada y fallback | 10% |
| Negocio y presentación | 15% |
| Integración, correcciones, reproducibilidad y memo | 20% |
