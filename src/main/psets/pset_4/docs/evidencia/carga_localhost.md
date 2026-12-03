# Prueba real de carga por localhost

Endpoint probado: http://127.0.0.1:5050 (tracking y registry).
Modelo: ssd-failure-modelo@champion, versión 5.
Run: ee39486d8f394a31898a059488f704eb.

Resultados:
- Resolución del alias y descarga del artefacto completo: correctas.
- Loader real de API: carga correcta, firma de 419 columnas y umbral 0.8350576162338257.
- GET /salud vía FastAPI TestClient: 200, modelo_cargado=true, recarga_fallida=false.
- GET /modelo: 200, metadatos de versión 5 coherentes.
- POST /predecir con primera fila del input_example registrado: 200, probabilidad 0.6781356334686279, decision=false, accion=continuar_monitoreo.
- Mismo ejemplo omitiendo una feature: 422.

El input_example contiene NaN; para enviarlo como JSON válido se convirtió NaN a null. No se imputó ni escaló el ejemplo: la API ejecutó el pipeline registrado.

Entorno temporal macOS Python 3.11.17 con requirements de API; XGBoost avisó que CUDA no estaba disponible y usó CPU. No se entrenó ni modificó el registry. Artefactos descargados bajo /tmp para la prueba.

Límites: prueba real del loader y endpoints mediante TestClient, no del contenedor Docker ni de paridad de métricas sobre el dataset completo. Dentro de un contenedor, 127.0.0.1 apunta al propio contenedor, no al túnel del host; el acceso desde Docker requiere verificación separada. La configuración del repositorio no se cambió: localhost se inyectó únicamente al proceso de prueba.
