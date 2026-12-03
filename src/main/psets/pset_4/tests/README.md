# Pruebas PSet 4

Desde pset_4: `PYTHONPATH=src/main/python python -m pytest tests/` con requirements.txt instalado.
Los tests offline usan el champion y dummy exportados reales, dependencias API y conectores simulados para errores. No usan credenciales ni servicios externos. La métrica por evento sigue pendiente de una muestra etiquetada adecuada; ver docs/evidencia/auditoria_y_pruebas.md.

Actualización: `docs/evidencia/fixture_etiquetado.md` documenta la muestra etiquetada ya extraída y la PR-AUC reproducida. También corrige la interpretación anterior de required/null: keys SMART obligatorias pueden contener null en medidas raw/medias/shifts legítimamente ausentes.


CI: `.github/workflows/pset4-ci.yml` en raíz Git, con job `pset4-ci`. Ejecuta todos los archivos test_*.py de este directorio en Python 3.12 y nuevamente en Docker `--network none`. Los fixtures champion/fallback, labeled_histories.parquet y referencias deben incluirse en el commit junto con el código; CI no regenera ni descarga modelos/datasets. La métrica del fixture etiquetado ya está implementada y registrada; reemplaza la nota histórica de falta de muestra anterior.
