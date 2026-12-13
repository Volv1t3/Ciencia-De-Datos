# Pendientes frente al PDF PSet 4

Fuente: [CD-PSet-4.pdf](requisitos/CD-PSet-4.pdf), 12 páginas. Estado tras la implementación offline de las secciones 7–9. Una implementación parcial o una propuesta no se presenta como criterio de aceptación cumplido.

| Sección y página | Qué falta para cerrar el requisito |
|---|---|
| §1, p1 | Completar la justificación cuantitativa del patrón batch: SLA de decisión, frecuencia/volumen diario representativo, costo de información vieja y condiciones de cambio a online. La elección y el replay ya existen |
| §3, p2 | Obtener la primera evidencia de Actions verde del PR. La suite local/offline y el workflow están implementados. Documentar que PR-AUC 0,209449 es regresión de una muestra enriquecida registrada por separado, no reproducción de la métrica poblacional del holdout |
| §4, p3 | Integrar el gate económico ya implementado en el flujo real de §7 y fijar k/presupuesto con el equipo. El rollback 5→6→5 se demostró con alias aislado, sin mover el champion de producción |
| §5, p3 y §6.3, p4 | Completar la demostración conjunta de deriva y reentrenamiento. Los ocho lotes, el target diferido y la alteración exacta ya se ejecutaron. La selectividad global sigue abierta: edad separa clean/alterado, pero clean aún presenta otros cambios reales o no calibrados |
| §6.2–6.3, p4 | Calibrar las otras 418 features con referencias temporales apropiadas. Resolver contadores acumulativos R_9/R_173 y cobertura sin silenciar anomalías reales. El candidato completo falló controles y no se activó. Solo edad tiene calibración validada |
| §6.2, p4 | Obtener OOF fechadas del H200 y construir una referencia de ventanas comparable para deriva conceptual. El adaptador existe, pero la CV original de dos meses y los prefijos maduros no son comparables, y media−2std es negativa. Los CSV de costos no contienen los scores/fechas necesarios |
| §6.4, p4 | Validar marcadores de un entrenamiento real cuando §7 exista. Feed, wrapper y consultas están implementados y probados con fixtures aislados. No se inventan eventos operacionales de entrenamiento |
| §7.1–7.2, p5 | Validar el flujo en Kestra 1.3.40 con los ejecutores configurados, correr H200 desde un SHA fijo y verificar su artefacto en la API CPU. Implementación y ciclo SQLite probados offline |
| §7.3, p5 | Verificar la primera publicación GHCR por SHA tras CI verde en `master` y levantar Compose con ese tag |
| §7.4, p6 | Ejecutar el ciclo sobre el holdout alterado en vivo y archivar comparación, pausa y dictamen. En la cohorte de 2.048 SSD solo dispara calendario al madurar el lote 8 |
| §8, p6 | Auditar los subgrupos sobre Snowflake con soporte de eventos, exportar R_198 y grabar la demostración del interruptor |
| §9, p6 | Completar el costo de R_198 en la cohorte y marcar los efectos de un ajuste real. El notebook 08 ya usa el replay versionado y la prueba completa de noviembre |
| §10, p7 | Estado por punto en [integracion_end_to_end.md](evidencia/integracion_end_to_end.md). Falta: corregir o justificar las observaciones abiertas del PSet 2 (`cambios.md` §1: ingesta sin trigger ni encadenamiento con dbt/OBT, flows importados a mano, `.idea/` versionada, hechos ALL/MC1, OBT con Snowpark Connect), llevar a la presentación las cifras que reemplazan las del pitch, MLflow en el arranque por defecto del Compose, build de Snowpark Connect, `extraido_en` del manifiesto H200 para el último eslabón de la [trazabilidad](evidencia/trazabilidad.md) y una corrida completa del README desde cero. Las decisiones cambiadas, incluida la infracción del embargo de julio, ya están en `cambios.md` §2 |
| §11, p7; demo p8 | Presentación ejecutiva final de 10–12 diapositivas, arquitectura simple, cifra de valor, riesgos y recomendación. Video de máximo 7 minutos con ingesta/OBT, API, rollback, deriva, entrenamiento/pausa y fallback. Estado por escena: [video/pendientes.md](video/pendientes.md) |
| Documento técnico p8–9 y entregables p12 | Memo generado: `docs/PSet4_memo_Arellano_Guaman_Perla_Teran.pdf` (9 páginas de cuerpo, diez secciones, enlace del video y anexos A–D), fuente en `docs/memo/`. Falta la captura de GitHub Actions en verde: guardarla como `docs/memo/figuras/ci_actions.png` y correr `bash docs/memo/construir.sh` |
| Repositorio p9–11 | `docs/corridas.csv` (193 corridas) y `docs/reentrenamientos.csv` (1) ya exportados del MLflow del H200 el 13-12-2026. Falta exportar `predicciones.csv`, `monitoreo.csv` y `alertas.csv` desde `S_CDATOS_PSET4` (cuenta con acceso: `python scripts/exportar_evidencia.py snowflake --simulation-id nov2019_2048ssd_20261202`; comando en [04_entrega.md](04_entrega.md)). Los diagramas `docs/arquitectura.png` y `docs/modelo_dimensional.png` ya están (generados con `docs/memo/figuras.py`). Los memos históricos PSet 1–3 y el pitch PSet 1 ya están presentes |
| Notebooks p11 | Restart + Run All de todos los notebooks en su runtime apropiado y guardar las salidas finales. El notebook 07 conserva resultados históricos y explica la calibración posterior, por lo que requiere reconciliación/ejecución final |

## Evidencia que ya existe

- API, firma de 419 features, fallback y auditoría: `tests/`, `docs/evidencia/`.
- Simulación: 2048 SSD, 50 204 observaciones por escenario, 100 408 clasificaciones, ocho lotes por escenario, sin targets prematuros.
- Promoción económica y rollback aislado: `docs/evidencia/promocion_y_rollback.md`.
- Alertas durables, MDC y transporte de eventos: `ciclo_de_vida_alertas.md`, `diseno_eventos_monitoreo.md`.
- Edad calibrada, warnings y límites restantes: `calibracion_psi.md`, `r9_r173_diagnosis.md`.
- Tests: 94 en host y 94 en la imagen CI Python 3.12 sin red. La evidencia live no sustituye la validación CI de GitHub ni el video final.
