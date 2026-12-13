# UI dbt restaurada

La UI devolvía 502 porque nginx conservaba la IP antigua del backend tras recrearlo para cargar el PAT. El backend sano tenía otra IP. Se configuró resolución periódica con el DNS de Docker y se montó el archivo nginx read-only, sin necesitar reconstruir el frontend para cambios de routing. Su healthcheck ahora consulta el API, no solo HTML estático.

La ausencia de proyectos tenía otra causa: el backend instalado usa `WICKD_DBT_PROJECTS_PATH`, `WICKD_DATA_DIR` y `WICKD_DBT_VENV_DIR`. Las variables antiguas DBT_UI no configuraban esa versión. Se corrigieron los nombres y se respaldó la metadata SQLite existente al volumen persistente antes de recrear el backend.

Verificación:

- GET del frontend `/api/projects` cambió de HTTP 502 a HTTP 200.
- `ssd_failure_prediction` se descubre en `/workspace/dbt-projects/ssd_failure_prediction`.
- Se abrió el proyecto en el navegador y se verificaron 17 modelos, tres sources y 139 tests.
- `nginx -t` aprobó la configuración.
- La suite offline Python 3.12 aprobó 105 tests. Las 11 pruebas del runner/UI también pasaron en host.

El usuario decidió conservar sin cambios la ingesta y el tratamiento de historia más datos nuevos. La propuesta temporal de reducir a cuatro meses se retiró antes de ejecutar reconstrucciones. Los modelos dbt y el job Spark mantienen su lógica anterior. Se conserva la corrección PAT ya verificada.

La IP del backend se resuelve dinámicamente conforme al [módulo proxy de nginx](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_pass), utilizando su resolver configurado. La fuente autoritativa de los nombres WICKD fue el `app/config.py` del backend instalado.
