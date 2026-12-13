# Proyecto end to end: estado de la sección 10 del PDF

Revisión del 2026-12-11 sobre `master` (`81b508e`). Cada punto del §10 (p. 7) se contrasta con lo que hay en el
repositorio. "Cumple" significa que la evidencia existe en el repositorio, no solo que hay una propuesta.

| # | Requisito | Estado | Evidencia | Qué falta |
|---|---|---|---|---|
| 1 | Un repositorio con la ingesta, dbt y Spark del PSet #2, los notebooks y `src/` del PSet #3 y lo del PSet #4 | Cumple, con otra estructura | `pset_4/` equivale a `proyecto_final/` (tabla de equivalencias en `docs/01_requisitos.md`). Lo heredado se copió con hash por archivo en `docs/requisitos/importaciones.json` | Decidir si se entrega con el nombre literal `proyecto_final/`. Los workflows viven en `.github/workflows/` de la raíz Git, fuera de `pset_4/`, porque GitHub no ejecuta workflows anidados |
| 2 | Un `docker-compose.yml` que levante Kestra, Spark, MLflow, la API y el tablero con un solo comando | Parcial | Kestra, Spark, dbt, API, ingesta, Prometheus y Grafana arrancan con `docker compose up` | **MLflow** arranca con el mismo comando (se quitó el perfil `local-mlflow` el 13-12-2026) y empieza vacío: el registro real está en el H200. **Snowpark Connect** usa una imagen que debe existir antes (`pull_policy: never`), así que en una máquina nueva falla. Ver "Decisiones pendientes" |
| 3 | README que reproduce desde cero: fuente → Raw → Bronze → Silver → Gold → OBT → EDA y modelo → registro → API → simulación → monitoreo → reentrenamiento | Cumple en orden; no verificado de punta a punta | `README.md`, sección "Orden end-to-end", pasos 1–11. Todas las rutas citadas existen | Nadie ha corrido la secuencia completa en una máquina limpia. El paso 5 (entrenamiento) exige el H200. Los pasos heredados del PSet #2 no se re-ejecutaron |
| 4 | Correcciones de los PSets #1 a #3 en `docs/cambios.md`: observación, cambio y archivo | Registrado; 3 observaciones abiertas | `docs/cambios.md` §1: el PSet #1 no tuvo observaciones escritas y el PSet #3 no está calificado. Las 7 observaciones del PSet #2 están registradas con su estado: 2 sin nada que corregir (calidad, dbt), 1 parcial (orquestación), 3 abiertas (star schema, OBT, infraestructura) y 1 que se aplica al memo final (figuras en el cuerpo) | Corregir o justificar en el memo: trigger y encadenamiento Bronze → dbt → OBT en Kestra, carga automática de flows, `.idea/` versionada, hechos ALL/MC1 duplicados y OBT con Snowpark Connect. Ver "Observaciones del PSet #2 que piden código" |
| 5 | Decisiones actualizadas en todo el proyecto y registradas en `docs/cambios.md` | Cumple en el registro | `docs/cambios.md` §2: 8 decisiones con antes, ahora, motivo, evidencia y archivos, más 3 compromisos del pitch (capacidad K, criterio de retirada, alcance) | Revisar que el memo final, la presentación y el pitch usen las decisiones vigentes (episodios repetibles, presupuesto de alertas, R_198, variante R) |
| 6 | Trazabilidad: predicción → versión → `run_id` → snapshot de la OBT → tablas Gold | Cumple 4 de 5 eslabones | `docs/evidencia/trazabilidad.md`: cadena, valores del champion v5 y consultas para seguir una predicción | El vínculo snapshot → corrida de la OBT (`OBT_MC1_RUN_AUDIT`) se resuelve por fecha. Falta registrar el `extraido_en` del manifiesto del H200 |
| 7 | Las cifras del pitch del PSet #1 se reemplazan por las de la sección 9 | Cumple | Pitch en `docs/historial/PSet1_pitch_Perla_Guaman_Teran_Arellano.pdf`. La presentación final y el memo (§9) usan las cifras propias: 42 frente a 18 fallas anticipadas, 312 frente a 212 revisiones, −1,9 % frente a la regla, y 11,9 % de precisión y 4,2 % de recall en lugar de las referencias del PSet 1 (memo: 71 % / 22 % / F0,5 49 %; pitch: 49 % / 18 % / F0,5 36 %) | — |

## Cifras del pitch que se reemplazan

| Pitch del PSet #1 (diapositiva) | Cifra del pitch | Reemplazo con resultados propios |
|---|---|---|
| Expectativas: "lo que el estado del arte logra sobre estos mismos datos" | Precisión 49 %, recall 18 %, F0,5 agregado 36 %, F0,5 por modelo 36–64 % | Champion v5 en la prueba de noviembre de 2019, por evento: precisión 11,86 %, recall 4,24 %, F0,5 ≈ 8,7 % (calculado a partir de esa precisión y ese recall). La referencia del estado del arte se puede citar, pero no como resultado del proyecto |
| Cadena de valor, paso 5: "menor costo esperado por 1.000 SSD-mes, a igual carga de alertas" | Promesa sin cifra | A k = 20: 135,58 (champion) frente a 139,30 (no actuar) y 138,26 (regla R_198), 2,7 % menos que no actuar. Solo gana para k entre 12 y 26 |
| Límite de capacidad K | K fijo definido por operaciones | Presupuesto de alertas por 1.000 SSD-mes; el de la regla de respaldo es 3,46 |
| Criterio de retirada | F0,5 mensual bajo el baseline dos meses seguidos, o alertas por encima de 2K | Los tres criterios de `etica.yml` (ver `docs/cambios.md` §2) |

Las cifras de datos del pitch (~500.000 SSD, 6 modelos, 5 centros, MC1 = 40,4 % de los SSD y 37,8 % de las fallas,
~7.000 tickets) describen la fuente y no cambian.

## Cifras de valor disponibles

Estas son las únicas cifras de valor que existen hoy. Ninguna es todavía el resultado final de la sección 9.

| Fuente | Resultado | Cómo leerlo |
|---|---|---|
| Prueba completa de noviembre de 2019 (PSet #3, 990 eventos) | Con k = 20, el champion cuesta 135,58 por 1.000 SSD-mes, la regla R_198 138,26 y no actuar 139,30: **2,7 % menos que no actuar**. El champion es la opción más barata para k entre 12 y 26; la regla gana desde k = 27 | Es la cifra con más soporte, pero la prueba se evaluó tres veces y los costos son relativos (C_FP = 1) |
| Replay de 2.048 SSD (PSet #4, notebook 08) | Tres episodios y cero aciertos en los dos escenarios; al lote 8 el champion cuesta 1,87 más que no actuar por 1.000 SSD-mes | Con 8–10 eventos anticipables no permite estimar ahorro |

Si la sección 9 final no cambia este cuadro, el pitch debe decir que el ahorro esperado es pequeño (≈ 3 % frente a
no actuar) y que solo existe para valores intermedios de k.

## Decisiones pendientes del equipo

1. **MLflow en el compose.** El PDF pide que un solo comando levante MLflow. Opciones: (a) sacar `mlflow` del perfil
   para que arranque siempre, aunque esté vacío, y documentar que el registro de producción es el del H200; o
   (b) dejarlo como está y justificarlo en el memo. La opción (a) cumple la letra del PDF sin cambiar la operación. **Resuelto el 13-12-2026 con la opción (a).**
2. **Snowpark Connect.** Para reproducir desde cero, el servicio debería tener `build` hacia el Dockerfile del
   PSet #2 en lugar de exigir una imagen preexistente.
3. **Nombre de la carpeta.** Entregar como `pset_4/` con la tabla de equivalencias, o empaquetar como
   `proyecto_final/` al final.

## Observaciones del PSet #2 que piden código

Ordenadas de menor a mayor riesgo para lo que ya funciona. Ninguna se aplicó todavía: tocan archivos compartidos y
necesitan acuerdo del equipo.

1. **`.idea/` versionada.** Sacarla del índice (`git rm -r --cached .idea`) y añadir `.idea/` al `.gitignore` de la
   raíz. No afecta a nada.
2. **Carga automática de flows.** Hacer que Kestra lea `src/main/kestra/flows` al arrancar, para no importarlos a
   mano. Hay que probarlo con la versión de Kestra del compose.
3. **Trigger y encadenamiento de la ingesta.** Añadir un `Schedule` a `bronze_ingestion.yml` y un flow que, después de
   Bronze, ejecute dbt (Silver/Gold). La descarga automática de los ZIP depende de que la fuente permita bajarlos sin
   intervención.
4. **Hechos ALL/MC1 y OBT en Snowpark Connect.** Cambiarlos obliga a reconstruir la OBT del champion. Se propone
   dejarlos como limitación explícita en el memo final.

## Insumos que faltan

- El `extraido_en` de `/datos/obt_mc1/manifiesto.json` en el H200 (para cerrar el punto 6).
- Las observaciones del PSet #3, cuando se califique.
