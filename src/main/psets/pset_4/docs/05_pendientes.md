# Pendientes frente al PDF PSet 4

Fuente: [CD-PSet-4.pdf](requisitos/CD-PSet-4.pdf), 12 páginas. Estado al preparar el PR de integración. Una implementación parcial o una propuesta no se presenta como criterio de aceptación cumplido.

| Sección y página | Qué falta para cerrar el requisito |
|---|---|
| §1, p1 | Completar la justificación cuantitativa del patrón batch: SLA de decisión, frecuencia/volumen diario representativo, costo de información vieja y condiciones de cambio a online. La elección y el replay ya existen |
| §3, p2 | Obtener la primera evidencia de Actions verde del PR. La suite local/offline y el workflow están implementados. Documentar que PR-AUC 0,209449 es regresión de una muestra enriquecida registrada por separado, no reproducción de la métrica poblacional del holdout |
| §4, p3 | Integrar el gate económico ya implementado en el flujo real de §7 y fijar k/presupuesto con el equipo. El rollback 5→6→5 se demostró con alias aislado, sin mover el champion de producción |
| §5, p3 y §6.3, p4 | Completar la demostración conjunta de deriva y reentrenamiento. Los ocho lotes, el target diferido y la alteración exacta ya se ejecutaron. La selectividad global sigue abierta: edad separa clean/alterado, pero clean aún presenta otros cambios reales o no calibrados |
| §6.2–6.3, p4 | Calibrar las otras 418 features con referencias temporales apropiadas. Resolver contadores acumulativos R_9/R_173 y cobertura sin silenciar anomalías reales. El candidato completo falló controles y no se activó. Solo edad tiene calibración validada |
| §6.2, p4 | Obtener OOF fechadas del H200 y construir una referencia de ventanas comparable para deriva conceptual. El adaptador existe, pero la CV original de dos meses y los prefijos maduros no son comparables, y media−2std es negativa. Los CSV de costos no contienen los scores/fechas necesarios |
| §6.4, p4 | Validar marcadores de un entrenamiento real cuando §7 exista. Feed, wrapper y consultas están implementados y probados con fixtures aislados. No se inventan eventos operacionales de entrenamiento |
| §7.1–7.2, p5 | Implementar `reentrenamiento.yml`: disparo por desempeño persistente y calendario, labels maduros, ventana justificada, misma preparación/hiperparámetros sin tuning, corrida MLflow fase=reentrenamiento con motivo, versión challenger, holdout compartido nunca visto, gate económico, pausa humana, aprobación/rechazo y cambio de alias. La plantilla sigue deshabilitada. PSI sin caída de desempeño no basta para entrenar |
| §7.3, p5 y entregables p12 | Implementar CD y publicación GHCR por SHA tras CI verde. El repositorio usa master, mientras el PDF dice main: explicitar la equivalencia o la decisión de rama. Compose acepta API_IMAGE, pero el CD no existe |
| §7.4, p6 | Ejecutar y conservar alerta → entrenamiento → challenger → comparación → pausa → decisión, incluyendo rechazo con motivo si no mejora |
| §8, p6 | Calcular desempeño/tasas por subgrupo con soporte, evaluar aceptabilidad y responsables de FP/FN, concretar al menos tres criterios observables de retirada y revisar supervisión humana de PSet 1. FORCE_FALLBACK funciona en tests, pero falta demostración operacional/video |
| §9, p6 | Comparar negocio lote por lote contra regla y no actuar, incluir efecto de reentrenamientos reales y responder si valió la pena actuar. Existen costos por k y helpers, no el análisis final completo |
| §10, p7 | Completar y verificar reproducción de cero hasta retrain, observaciones docentes PSet 1–3 en cambios.md, decisiones coherentes, trazabilidad explícita predicción → modelo/run → snapshot OBT → Gold y cifras del pitch actualizadas. Mantener visible la infracción histórica de embargo de julio en PSet 3 |
| §11, p7; demo p8 | Presentación ejecutiva final de 10–12 diapositivas, arquitectura simple, cifra de valor, riesgos y recomendación. Video de máximo 7 minutos con ingesta/OBT, API, rollback, deriva, entrenamiento/pausa y fallback |
| Documento técnico p8–9 y entregables p12 | Memo final de hasta 12 páginas sin anexos, con las diez secciones exigidas y enlace del video, resultados y limitaciones. Usar nombres de PDF requeridos |
| Repositorio p9–11 | Exportar CSV finales de PREDICCIONES, MONITOREO, alertas, todas las corridas y reentrenamientos. Añadir diagramas finales arquitectura/modelo dimensional y pitch histórico PSet 1. Los memos históricos PSet 1–3 ya están presentes |
| Notebooks p11 | Restart + Run All de todos los notebooks en su runtime apropiado y guardar las salidas finales. El notebook 07 conserva resultados históricos y explica la calibración posterior, por lo que requiere reconciliación/ejecución final |

## Evidencia que ya existe

- API, firma de 419 features, fallback y auditoría: `tests/`, `docs/evidencia/`.
- Simulación: 2048 SSD, 50 204 observaciones por escenario, 100 408 clasificaciones, ocho lotes por escenario, sin targets prematuros.
- Promoción económica y rollback aislado: `docs/evidencia/promocion_y_rollback.md`.
- Alertas durables, MDC y transporte de eventos: `ciclo_de_vida_alertas.md`, `diseno_eventos_monitoreo.md`.
- Edad calibrada, warnings y límites restantes: `calibracion_psi.md`, `r9_r173_diagnosis.md`.
- Tests: 94 en host y 94 en la imagen CI Python 3.12 sin red. La evidencia live no sustituye la validación CI de GitHub ni el video final.
