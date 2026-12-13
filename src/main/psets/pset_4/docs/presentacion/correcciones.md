# Correcciones a la presentación ejecutiva (13-12-2026)

Motivo: el video de la demo (escena 7) muestra `FORCE_FALLBACK=true` respondiendo con el
dummy del PSet #3 (`pset3-dummy-prior`, cero alertas). La regla R_198 no está exportada ni
montada en la API. La presentación decía que el interruptor "vuelve a la regla actual"; se
alinea con lo que muestra el video.

Fuente: el artefacto de claude.ai "Antes de que falle – Presentación ejecutiva" (no hay fuente
en el repositorio). Los cambios ya están aplicados en el artefacto (versión `1797201713-2d26`).
El PDF se volvió a exportar desde el artefacto y reemplazó
`docs/PSet4_presentacion_Arellano_Guaman_Perla_Teran.pdf` el 13-12-2026, con el mismo nombre.

| Diapositiva | Antes | Después |
|---|---|---|
| 5 (arquitectura) | "y con un interruptor se vuelve a la regla actual sin detener el servicio." | "y con un interruptor se apaga el modelo sin detener el servicio." |
| 8 (simulación) | "revisiones pagadas sin evitar ninguna emergencia: en esta prueba se perdió plata" | "revisiones pagadas sin evitar ninguna emergencia: en esta prueba costó más de lo que ahorró" |
| 10 (retirada), recuadro "Interruptor de respaldo" | "Con un solo cambio el servicio usa la regla actual, sin detener nada. Ya está probado: así queda mientras tanto." | "Con un solo cambio el modelo se apaga sin detener el servicio. Ya está probado. Conectar la regla actual como respaldo automático queda pendiente; mientras tanto la regla actual sigue operando como hoy." |
| Anexo, fila Modelo | "XGBoost, versión en producción v5 (alias champion en MLflow); respaldo: regla sobre R_198" | "XGBoost, versión en producción v5 (alias champion en MLflow); respaldo instalado: dummy del PSet 3; regla sobre R_198 exportable, pendiente de instalar" |

Revisadas sin cambio:

- **Diapositiva 11 (recomendación).** "Mientras tanto, la regla actual sigue operando y el
  sistema queda apagado con el interruptor de respaldo…" no afirma que el respaldo sea la regla.
- **Diapositiva 10, tabla, fila 1.** "Operaciones activa el interruptor y vuelve a la regla
  actual" describe el proceso de negocio: se apaga el modelo y se sigue con la regla manual que
  hoy opera. No afirma que la API sirva la regla.
