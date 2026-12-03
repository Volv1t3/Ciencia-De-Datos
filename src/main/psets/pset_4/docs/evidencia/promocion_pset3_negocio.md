# Inspección PSet 3: costo de negocio, CV y evidencia de promoción

Fecha: 2026-12-02. Fuentes inspeccionadas: código original de pset_3, notebooks 03/04/05, memo PSet 3 (pp. 2–6), CSV exportados y MLflow en http://127.0.0.1:5050. Consulta read-only: no se modificaron runs, modelos, aliases ni entrenamiento.

## Fórmula y unidad

`pset_3/src/pipeline.py:673–683` implementa:

C(k) = 1000 * (FP + k * FN) / M

- A = episodios de alerta abiertos.
- H = episodios acertados, falla entre 7 y 30 días después del inicio.
- E = discos con falla anticipatable; al menos una observación a 7–30 días de la falla.
- FP = A − H; incluye alertas tardías o demasiado tempranas, no solo filas negativas alertadas.
- FN = E − H; eventos que no fueron anticipados en la ventana útil.
- M = número de pares únicos SSD/fecha observados dividido por 30: exposición en SSD-mes.
- C_FP = 1, C_FN = k, k ∈ [1,50]. Unidades de costo relativo por 1.000 SSD-mes; no dólares reales.

No se aplica costo explícito a TP/TN. Un episodio silencia 30 días al SSD. No sustituir estas cuentas por confusion_matrix de TARGET_30D por fila: sus unidades y ventana de acierto son distintas. Una alerta a 1–6 días puede ser tardía e inútil para negocio aunque TARGET_30D de esa fila sea positivo.

## Qué se hace durante CV

`EmbargoTimeSeriesSplit`: 4 bloques expansivos de validación de 2 meses, febrero–septiembre 2019, con embargo de 30 días. Entrenamiento con todos los discos que fallan y 15% de sanos en las comparaciones optimizadas finales; la validación conserva todas las filas.

`evaluar_cv` calcula PR-AUC por evento en cada validación. ResultadoCV.resumen registra media y desviación muestral ddof=1 de esos PR-AUC. `experimentos.correr` y `tuning` registran métricas `cv_pr_auc_evento_pliegue0..3`, `cv_pr_auc_evento_media` y `cv_pr_auc_evento_std`, junto con entrenamiento, AP por fila y tiempo.

Las predicciones OOF se guardan en Parquet del filesystem del H200, con SSD_KEY, OBSERVATION_DATE, DAYS_TO_FAILURE, TARGET_30D, score y pliegue. No se suben como artefacto por esa función. El modelo guardado en la corrida CV es el último modelo de pliegue, no los cuatro modelos.

## Cómo se utiliza la CV para negocio

Notebook 05, celdas 7, 11, 13, 16 y 20:

1. Cargar y agrupar las predicciones OOF de cada modelo.
2. Elegir presupuesto de operación en el punto de máximo F0.5 por evento sobre OOF agrupado.
3. Para cada k, `presupuestos_por_k` busca el costo mínimo sobre la curva OOF y guarda el presupuesto de alertas correspondiente. Incluye la alternativa no alertar cuando conviene.
4. En prueba noviembre, trasladar ese presupuesto, no el valor numérico de tau. `umbral_para_presupuesto` usa scores/fechas para contar episodios y no mira etiquetas. Los empates de scores hacen que el presupuesto sea una cota, no igualdad exacta.
5. `costo_con_presupuesto` mide el costo con etiquetas de prueba. La tabla por k se exporta a `pset_3/docs/costo_por_k.csv`. Otra tabla separada compara los modelos a un mismo presupuesto (`prueba_mismo_presupuesto.csv`).

La curva económica por k usa presupuestos elegidos independientemente para cada modelo y k. No representa necesariamente el costo del único `tau_operacion` usado en serving. El memo p2 justifica abandonar tau=1/(1+k): scores no calibrados por fila debido al submuestreo/pesos y costos contados por episodio.

## Verificación actual de MLflow

La evidencia estructurada de la consulta está en `promocion_pset3_mlflow.json`. Experimento 2: 192 runs no eliminados, incluidos runs etiquetados como reemplazados; 140 con PR-AUC por pliegue.

| Alias | Versión | Run final | Run CV vinculado |
|---|---|---|---|
| champion | 5 | ee39486d8f394a31898a059488f704eb | 01d872ac943c4a82803021a442e6a852 |
| challenger | 6 | b69b085d65324ddb8a6b11aa65e7c5e8 | 94c701b0979c4571af4090652eff8861 |

Los runs finales enlazan a CV mediante tag corrida_cv. Ambos usan el mismo hash de snapshot y train/test declarados.

| Modelo | CV PR-AUC media | CV PR-AUC std | Presupuesto operativo / 1.000 SSD-mes | tau final |
|---|---:|---:|---:|---:|
| XGBoost champion | 0.020527451660 | 0.019181570445 | 2.545767783453 | 0.835057616234 |
| Bosque challenger | 0.020276485488 | 0.017360796324 | 3.939604443171 | 0.777891695499 |

No hay métricas de costo operacional por fold ni media/std de ese costo en los runs inspeccionados. Las únicas claves relacionadas con costo son:

- k_equilibrio_vs_regla = 9 para ambos runs finales: punto del barrido de costo, no dispersión CV.
- costo_usd = 0 en tres corridas llm_gemini: costo de llamadas API del LLM, no costo FP/FN.

Los cuatro runs seleccionados no tienen artefactos de run en raíz; sus logged models contienen MLmodel/code/model.pkl/entornos/input examples, no OOF ni CSV económico. El CSV económico y comparacion_pareada.csv están en el checkout. Este último contiene diferencias de PR-AUC, no de costo.

## Ejemplo económico confirmado en CSV y memo p6

| k | Champion | Challenger | Regla R_198 |
|---|---:|---:|---:|
| 10 | 69.634689 | 68.825637 | 69.873886 |
| 20 | 135.582918 | 139.262342 | 138.256305 |
| 50 | 333.385394 | 344.114117 | 327.095900 |

Menor es mejor. Con k=20, no alertar cuesta 139.297518: champion ahorra ~2.67%. El memo concluye challenger más barato para k=9..11, champion para k=12..26 y regla desde k=27. No fija un k de negocio único. Por tanto k=20 es ilustrativo, no una decisión nueva de operación.

## Consecuencia para PSet 4

La desviación CV registrada es de PR-AUC (adimensional), no de costo por 1.000 SSD-mes. No es válido comparar una mejora monetizada/relativa de costo con 0.01918 ni usar k_equilibrio como si fuera una varianza.

Para calibrar la propuesta de `03_operacion.md`, hacen falta las OOF reales y pareadas, y definir primero k y política operativa:

- Rutas esperadas según notebooks: $DATOS_DIR/oof/04/xgboost_optimizado.parquet, $DATOS_DIR/oof/04/bosque_optimizado.parquet; baseline en $DATOS_DIR/oof/03/regla_R_198.parquet, más JSON de resumen/manifiesto. No se descargaron estos archivos grandes en esta inspección.
- Verificar mismos SSD/fechas/pliegues y snapshot, calcular FP/FN/exposición/costo por fold en ambos modelos con la política fijada, y registrar diferencias pareadas Δ_f=C_champion,f−C_challenger,f y std(Δ_f, ddof=1).
- Propuesta: en el mismo lote etiquetado excluido de ambos entrenamientos, exigir Δ_lote > std(Δ_f), antes de pausa humana. Es una propuesta pendiente calibrar, no una regla implementada ni una prueba de significancia estadística.
- Distinguir evaluar tau fijo realmente desplegado de evaluar a presupuesto común recalculado sin etiquetas. No exigir el mismo tau numérico a modelos con escalas diferentes.
- Si el presupuesto se optimiza con todas las OOF y luego se evalúa en esos mismos folds, la variación de costo es descriptiva tras selección, no una estimación independiente. Para evidencia no sesgada, fijar presupuesto previamente o calibrarlo solo con datos anteriores al fold evaluado.
- No obtener supuestas OOF puntuando los folds históricos con los modelos finales: fueron entrenados con esas fechas. Eso mezclaría train/evaluación.
- Cuatro folds expansivos no son independientes. Una std entre ellos es una guarda operativa descriptiva, no una garantía estadística. La prueba de noviembre ya se consultó tres veces según el memo: no reutilizarla para calibrar una promoción pretendidamente nueva.

No se cambió PSet 3 ni se implementó promocion.py en esta etapa: primero se establece qué evidencia existe y qué falta.
