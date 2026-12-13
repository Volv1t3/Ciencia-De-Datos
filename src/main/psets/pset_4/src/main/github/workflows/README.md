# GitHub Actions PSet 4

La implementación activa está en `.github/workflows/pset4-ci.yml` de la raíz Git, cuatro niveles por encima de pset_4. Este directorio documenta la relación tecnológica; GitHub no ejecuta workflows anidados aquí.

Nombre: PSET 4 CI. Job: pset4-ci. Concurrency group: pset4-ci-<PR o ref>.

En cada push/PR y ejecución manual: instalar requirements.txt con Python 3.12, ejecutar todos los tests PSet 4, construir imágenes API/ingesta con --pull --no-cache, comprobar aislamiento y volver a ejecutar tests en la imagen derivada del API con --network none. Publica reportes JUnit como artifact por 14 días.

Usa champion/fallback exportados y muestra etiquetada versionada, sin MLflow/Snowflake/Kestra remotos. MLflow es dependencia Python para leer el artefacto local, no un servicio de CI. No requiere secrets ni publica imágenes en esta etapa. El CD de GHCR queda como requisito separado.

`cd.yml` publica la API por SHA después de CI verde en la rama predeterminada (`master` o `main`). Compose consume la imagen por `API_IMAGE`. La promoción del modelo se controla en Kestra y Registry.
