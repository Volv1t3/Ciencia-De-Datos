# Evaluación y promoción

`evidence.py` define la evaluación compartida y madura. `evaluacion.py` aplica el presupuesto CV a scores reales, sin usar labels para elegir el umbral. `promocion.py` compara mejora de costo con variación económica entre folds. El control del registro reside en `registry/`, separado de entrenar modelos.

El entrenamiento y la aprobación humana de Kestra pertenecen al §7 y siguen pendientes. Ver `docs/evidencia/promocion_y_rollback.md`.
