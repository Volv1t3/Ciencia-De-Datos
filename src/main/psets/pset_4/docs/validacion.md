# Validación de esta etapa — 2026-12-02

- `docker compose --env-file src/res/env/.env.example config --quiet`: aprobado; no se imprimieron credenciales ni se arrancaron servicios.
- Parseo de todos los YAML, JSON y fuentes Python: aprobado.
- Contextos/Dockerfiles y bind mounts locales de Compose: existen.
- Inventario SHA-256: 144 entradas importadas sin cambios; 3 adaptadas deliberadamente (Compose, plantilla de entorno y requirements Spark).
- Smoke con FastAPI TestClient: `/salud` devuelve 200 y modelo_cargado=false; `/metrics` expone contador/histograma; 404 se contabiliza con ruta acotada; `/predecir` aún no existe.
- Smoke ejecutado en Python 3.14 temporal; NO valida el contenedor Python 3.12 ni las dependencias del modelo.
- `git diff --check`: aprobado para cambios rastreados. Comprobación adicional de whitespace en los archivos nuevos de scaffold (los archivos heredados mantienen su formato).

No se construyeron imágenes, arrancaron contenedores, accedió a Snowflake/H200, ejecutó entrenamiento ni validó visualmente Grafana.
Los YAML Kestra nuevos son plantillas deshabilitadas con tareas vacías: parseo sintáctico no equivale a validación de un flow ejecutable.
No hay pruebas de inferencia aprobadas ni fixture real; no hay CI/CD activo. Ver matriz para pendientes funcionales.
