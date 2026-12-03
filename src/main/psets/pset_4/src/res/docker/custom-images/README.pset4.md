# Imágenes PSet 4

- Dockerfiles pset2 y semana05: copiados para Spark/Snowpark/dbt; contextos definidos por Compose.
- Dockerfile.pset3.mlflow: mismo servidor 3.1.1 de H200, usado por Compose con backend SQLite local independiente.
- Dockerfile.pset3.gpu: referencia H200, no conectado a Compose. Su contexto sería src/main/python/training (requirements/constraints); requiere host NVIDIA y montar datos. Revisar locks y paths antes de ejecutar.
- Dockerfile.pset4.api: base FastAPI, aún sin dependencias de inferencia.

No se construyeron imágenes ni se descargó el modelo en esta etapa.
