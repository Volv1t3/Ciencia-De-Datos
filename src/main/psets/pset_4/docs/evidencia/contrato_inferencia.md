# Validación del contrato de inferencia

El archivo adjunto input_example.json coincide en nombres y orden con las 419 columnas del MLmodel descargado del champion v5. La firma real se conserva como fixture en tests/fixtures/champion_signature.json. El ejemplo es un DataFrame en formato split (columns/data), no una firma de tipos ni límites de dominio.

La API acepta una fila como objeto JSON plano. Pydantic genera los campos a partir de la firma de la versión cargada: floats estrictos finitos, campos explícitos obligatorios, null solo donde la firma permite faltantes, columnas adicionales prohibidas. No se aceptan targets ni metadatos con fuga como features. Los ejemplos MLflow con NaN deben enviarse con null para JSON estándar.

PSet 3 FeaturesDerivadas añade N_CRITICAL_DEGRADING_30D, cuenta shifts positivos y convierte a float32 para XGBoost; el árbol maneja NaN de forma nativa. La API llama predict_proba al pipeline ajustado completo sin fit ni transformación adicional. Las copias locales de features/configuración no sustituyen el código y estado incluidos en el artefacto registrado.

El servicio de inferencia mantiene orden de columnas, obtiene clase 1 y valida probabilidad finita [0,1]. La respuesta tiene contrato Pydantic explícito: UUID, probabilidad, decisión booleana, acción, versión, run_id y umbral. La comparación es score >= tau_operacion del mismo run/version.

No se impone positividad a todas las features: los shifts pueden ser negativos. PSet 3 no define rangos completos ni categorías: firma actual exclusivamente numérica. Un ejemplo de cinco filas no establece mínimos/máximos válidos. Falta confirmar la redacción de la acción frente al memo original de PSet 1; revisar_mantenimiento/continuar_monitoreo expresa la propuesta operativa actual.

Pendientes separados: persistencia de predicciones Snowflake, fallback real, prueba de métrica del modelo con muestra fija y validación semántica de dominio que se documente posteriormente. La carga real v5 y una predicción real ya se verificaron en carga_localhost.md; no se afirma paridad de métricas del dataset completo.

Actualización: `docs/evidencia/fixture_etiquetado.md` documenta la muestra etiquetada ya extraída y la PR-AUC reproducida. También corrige la interpretación anterior de required/null: keys SMART obligatorias pueden contener null en medidas raw/medias/shifts legítimamente ausentes.
