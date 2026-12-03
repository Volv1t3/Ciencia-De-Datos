# Contrato MC1: evidencia y límites

Fuentes preservadas en docs/historial: PSet1_memo_Perla_Guaman_Teran_Arellano.pdf y PSet2_memo.pdf.

## Acción

PSet 1, p1 y p3–4: score >= umbral genera alerta preventiva de revisión y migración; el equipo de almacenamiento/SRE confirma redundancia, criticidad y repuestos antes de intervenir. La API devuelve `alerta_preventiva_revision_y_migracion` o `operacion_normal`. No ejecuta migraciones, reemplazos ni tickets externos. Cambian los valores anteriores de accion; consumidores deben actualizarse.

Se conserva tau_operacion del modelo PSet 3. PSet 1 propuso 1/(1+k), pero PSet 3 seleccionó presupuesto de alertas: no se sustituye el umbral del run por la fórmula inicial. Tampoco se implementa deduplicación de episodios en esta petición individual.

## Límites de entrada

PSet 2 p5, build_mc1_obt.py build_window_registry/build_derived_temporal_features y validación validate_rolling_features: ventanas por días con grain único SSD-día, conteos en [0,7], [0,14], [0,30], incluidos PREV_COUNT. MEAN_VALID y MEAN_SHIFT_VALID pertenecen a {0,1}. PSet 3 datos.py calcula DAYS_SINCE_FIRST_SEEN por diferencia de fechas: entero no negativo. El wire type sigue siendo float, como la firma MLflow. Campos presentes explícitamente, null solo según opcionalidad de firma.

Los 419 campos son numéricos. Las banderas tienen vocabulario numérico {0,1}; no hay categorías de texto para la inferencia. MODEL_CODE=MC1 identifica la población y es metadata excluida de features, no se agrega al request. TARGET_30D y LABEL_STATUS son etiquetas, no categorías de entrada.

No se impone [0,100] a SMART normalizado ni positividad universal a SMART raw: la fuente anonimizada y el parsing decimal no establecen esos límites. MEAN_SHIFT admite negativos. No se recalculan ventanas a partir de una fila; el consumidor entrega features OBT.

## Análisis observado

Se inspeccionaron EDA_MC1_OBT_CloudComputingEnabled.ipynb (menú/celdas de feature_target_summary), EDA SMART 2018/2019 y los exports de disponibilidad/completitud MC1. Estos últimos documentan nulos estructurales, no rangos universales. El resumen interactivo de OBT analiza features seleccionadas; no establece cobertura de extrema para los 419 campos.

rangos_observados_pset2.csv resume mínimos/máximos finitos de las 54 features del CSV mc1_muestra_experimentos.csv. Es una muestra histórica del prototipo, con selección por clase y períodos, contiene R y N y cubre solo parte de la firma actual. Sus extremos son descriptivos para monitoreo, no límites de aceptación ni referencia train del champion. No se convierten en límites para evitar fuga de evaluación y rechazos de observaciones válidas futuras.

## Validación

Cuatro tests de contrato/recarga/dominio aprobados. Incluyen conteos fraccionarios/fuera de ventana, banderas fuera de {0,1}, edad negativa/fraccionaria y shifts negativos válidos. Todas las filas del input_example adjunto pasan las restricciones nuevas. No se reconstruyó ni desplegó el contenedor en esta etapa.

Actualización: `docs/evidencia/fixture_etiquetado.md` documenta la muestra etiquetada ya extraída y la PR-AUC reproducida. También corrige la interpretación anterior de required/null: keys SMART obligatorias pueden contener null en medidas raw/medias/shifts legítimamente ausentes.
