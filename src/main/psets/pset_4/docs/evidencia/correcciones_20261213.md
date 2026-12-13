# Correcciones de coherencia con el video (13-12-2026)

Rama `fix/pset4-coherencia-entrega`, desde `master` 09208f0. Sin push ni PR. El video de la demo no se tocó: todo lo
demás se alineó con lo que muestra. No se cambió ninguna cifra de resultados y no se reentrenó nada.

## Qué cambió, por bloque

| Bloque | Commit | Cambio |
|---|---|---|
| 1. Interruptor de respaldo | `d790694` | El memo (resumen, tabla de retirada §8, párrafo del interruptor, §10), `03_operacion.md`, `etica_y_negocio.md` y el comentario de `etica.yml` ahora dicen lo que muestra la escena 7: `FORCE_FALLBACK` responde con `pset3-dummy-prior` (cero alertas). La regla R_198 es exportable pero no está montada en `FALLBACK_EXPORTED_DIR`. El valor `response` de `etica.yml` no se cambió porque lo lee el código. Presentación: diapositivas 5, 8 y 10 y anexo, ver [correcciones de la presentación](../presentacion/correcciones.md) |
| 2. CSV de evidencia | `c06f7e6` | Nuevo `scripts/exportar_evidencia.py` (`mlflow`, `snowflake`, `alertas-store`). Exportados del MLflow del H200: `docs/corridas.csv` (193 corridas: 172 tuning, 11 candidato, 6 final, 3 baseline, 1 reentrenamiento) y `docs/reentrenamientos.csv` (1 corrida, `b4eccefc…`). Comandos en `04_entrega.md` |
| 3. Flujos de Kestra del video | `2b16e6a` | `alerta_deriva_lote5.yml` (escena 5) y `revision_reentrenamiento.yml` (escena 6, pausa `dictamen`) en `src/main/kestra/flows/`, con cabecera de flujo de demo y su equivalente de producción (`monitoreo.yml`, `reentrenamiento.yml`). Añadidos a `README.pset4.md` y a `FLOWS` de `data_demo/manage.py`. El memo §6/§10 ya no dice que el flujo no está versionado |
| 4. Compose e imagen | `fd94ed1` | Se quitó el perfil `local-mlflow`: `docker compose --env-file src/res/env/.env up -d --build` levanta también MLflow (vacío; el de producción vive en el H200). Ningún servicio dependía de ese perfil. `.env.example` fija `API_IMAGE=ghcr.io/volv1t3/ciencia-de-datos:09208f00694faa12b4f825163a700c631ea829d1` (última corrida de `PSET 4 CD` en verde; el manifiesto existe en GHCR) y deja `pset4-api:local` comentado. README, memo, `02_contrato_modelo.md` e `integracion_end_to_end.md` actualizados |
| 5. Pruebas de comportamiento | `893680e` | Dos pruebas nuevas en `tests/test_comportamiento.py` con el champion v5 real y `labeled_histories.parquet`; las dos existentes se conservan. Resultados en la sección siguiente |
| 6. Menores | `d5c463a` | `.idea/` fuera del índice y en el `.gitignore` de la raíz; fila "Infraestructura (8/10)" en **Hecho**. `docs/modelo_dimensional.png` (nueva función en `docs/memo/figuras.py`) y `docs/arquitectura.png`. La caja de la API de la figura de arquitectura decía "respaldo: regla R_198"; ahora dice "respaldo: dummy PSet 3". `.github/workflows/pset4-ci.yml` → `ci.yml` con `name: PSET 4 CI` intacto (`cd.yml` se dispara por ese nombre). "(al 13-12-2026)" en el PSet #3 |
| 7. PSet #1 y Bronze | `1f7dcda` | `cambios.md` §1: tabla con las cinco observaciones del PSet #1 (3 cerradas, 1 abierta: k sin patrocinador, 1 no aplica). `bronze_ingestion.yml`: `Schedule` diario a las 02:00 (Guayaquil) que carga el día anterior, con `disabled: true` y comentario sobre la fuente histórica cerrada. Fila de Kestra en **Hecho**. Memo §3 y §10 alineados |
| Memo | `6657c45` | Reconstruido con `construir.sh` |

## Resultados de las pruebas de comportamiento

- **R_198/R_197 al máximo frente a 0.** Se usa como máximo de referencia el mayor valor observado en el fixture para
  el valor del día y las medias de 7, 14 y 30 días. La probabilidad sube de 0,694 a 0,851 en la fila probada, y sube en
  las 662 filas. R_197 vale 0 en todo el fixture, así que en la práctica la prueba solo ejercita R_198.
- **Medianas por `TARGET_30D`.** 0,760 para los días con falla en 30 días (211 filas) frente a 0,649 para los demás.
- Ninguna falló contra el modelo. En la primera corrida falló una precondición mía, que exigía máximo positivo también
  para R_197. Se corrigió la precondición; el modelo no se tocó. El hallazgo quedó en el memo §5.

## Verificación final

- **pytest:** `121 passed` (119 funciones, 121 casos recolectados). Se corrió en un contenedor Python 3.12 sin red
  (`--network none`, `PYTHONPATH=src/main/python`, MLflow apuntando a un puerto cerrado, como en CI) con el árbol final
  de la rama, en el H200. En Windows los archivos que importan `fcntl` no se recolectan, por eso no se usó la laptop.
  CI de GitHub no ha corrido sobre esta rama porque no hay push.
- **`bash docs/memo/construir.sh`:** `OK: docs/PSet4_memo_Arellano_Guaman_Perla_Teran.pdf · cuerpo: 11 páginas
  (contando la sección Anexos)`. Se corrió en una imagen Debian con pandoc, xelatex y poppler. Se revisaron renderizadas
  las páginas 3, 5, 6, 8 y 10.
- **Compose:** `docker compose --env-file src/res/env/.env.example config --services` incluye `mlflow` sin perfil. No se
  levantó el stack completo.

## Pendiente por falta de acceso

| Qué | Por qué no se cerró | Cómo cerrarlo |
|---|---|---|
| `docs/predicciones.csv`, `docs/monitoreo.csv`, `docs/alertas.csv` | Viven en `S_CDATOS_PSET4.S_CDATOS_OPERACIONES` (`AUDITORIA_CLASIFICACIONES` y `MONITOREO`), que solo es accesible con la cuenta de Snowflake que corrió la simulación. `alert_lifecycle_live.json` no sirve para `alertas.csv`: solo guarda conteos, no el detalle de cada alerta | Desde `pset_4/`, con el `.env` de esa cuenta: `PYTHONPATH=src/main/python python scripts/exportar_evidencia.py snowflake --simulation-id nov2019_2048ssd_20261202`. Alternativa para alertas, en el H200: `python scripts/exportar_evidencia.py alertas-store --store <store de la simulación>`. Control: 32 alertas activas por escenario en el lote 1 |
| PDF de la presentación | La fuente es el artefacto de claude.ai, ya corregido (versión `1797201713-2d26`); el PDF se exporta desde su página | Exportar el PDF y reemplazar `docs/PSet4_presentacion_Arellano_Guaman_Perla_Teran.pdf` con ese mismo nombre |
| YAML exacto de los flujos del video | El Kestra del H200 (`pset4-kestra`) pide credenciales que no tengo y su directorio no es legible. Los dos flujos se reconstruyeron con los nombres de tarea de `demo.py` y los montajes del worker (`/psi.json`, `/proof.json`, `/reviews`). Se validó el YAML y que la comparación da 9,10 frente a 64,48 (no elegible), pero no se ejecutaron en Kestra | Con acceso al Kestra del H200: `GET /api/v1/main/flows/ssd_failure_prediction.pset4/{alerta_deriva_lote5,revision_reentrenamiento}`, comparar con los YAML versionados y reemplazarlos si difieren |
| Regla R_198 como respaldo | Exportarla y montarla en la API del H200 cambia un servicio que no es mío | `python -m retraining.respaldo` y montar la salida en `FALLBACK_EXPORTED_DIR` en `docker-compose.api.yml` |
