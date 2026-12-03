# Qué ocurre con R_9 y R_173

La evidencia apunta a acumulación temporal normal de contadores y una referencia de monitoreo demasiado estática. No se demostró corrupción de entrenamiento, un error de preprocesamiento ni deterioro del desempeño del modelo. La expresión anterior «fallaron validación» se refería a que los umbrales candidatos no mantenían silenciosos los controles históricos, no a una validación de calidad que declarara inválidas las columnas.

## Lo que el repositorio ya documentaba

- `pset_3/docs/memo/memo.md`, sección EDA, registra deriva temporal fuerte en entrenamiento, edad mediana de 81 a 563 días, contadores monótonos y distribuciones con colas largas. La CV temporal fue una respuesta explícita a esas condiciones.
- El modelo champion usa la variante R. R es raw y N es la representación normalizada por el fabricante, según PSet 2. El proyecto interpreta SMART 9 como horas encendido y SMART 173 como desgaste/borrados. La semántica exacta de SMART es dependiente del fabricante, por lo que la interpretación se contrasta aquí con el comportamiento observado.
- `pset_3/src/pipeline.py:247` confirma que XGBoost recibe valores raw como float32 y la feature derivada. No usa el escalado estándar de las familias lineales/MLP.
- `build_window_statistics` de PSet 2 calcula `MEAN_7D`, `MEAN_14D` y `MEAN_30D` con `avg` de la misma señal. Si aumenta el contador, aumentan sus medias. Las ocho columnas señaladas son dos contadores y seis transformaciones relacionadas, no ocho fallas independientes.

## Medición sobre el extracto histórico congelado

Se analizaron las 31 644 filas de controles Snowflake previamente extraídas, con enero–junio y agosto–septiembre de 2019. Julio se mantuvo excluido. Se ordenaron las observaciones por SSD y fecha para separar el envejecimiento dentro de un mismo disco de los cambios de composición de la flota.

| Medida | R_9 | R_173 |
|---|---:|---:|
| Mediana en la referencia pooled 2018–septiembre 2019 | 9567,5 | 66 |
| Mediana de controles de enero 2019 | 10404 | 87,5 |
| Mediana de controles de septiembre 2019 | 16055 | 227 |
| SSD presentes tanto en enero como en septiembre | 460 | 460 |
| Fracción de esos SSD cuyo contador aumentó | 100 % | 88,48 % |
| Mediana del incremento por día, por SSD emparejado | 23,9917 | 0,4949 |
| Fracción no decreciente de intervalos dentro del SSD | 100 % de 31 130 intervalos | 100 % de 31 131 intervalos |

La tasa de R_9 coincide aproximadamente con 24 horas de funcionamiento por día. La distribución de R_173 también se desplaza dentro de los mismos discos, aunque su tasa varía con el disco y la carga. Esto respalda acumulación de uso/desgaste. No prueba que todos los discos estén sanos ni que el modelo conserve desempeño.

## Por qué la política anterior alerta

La referencia mezcla 2048 SSD-días de 128 SSD desde enero de 2018 hasta septiembre de 2019. Por construcción mezcla muchos niveles antiguos, más bajos. Los umbrales candidatos se aprendieron usando enero–junio de 2019 frente a esa mezcla. Agosto y septiembre contienen niveles acumulados mayores, incluso con la misma fórmula de features y los mismos discos.

Para R_9 el máximo PSI de los bloques de fit fue 0,9247, frente a 1,1676–1,7901 en validación. Para R_173 fue 0,3922, frente a 0,4822–0,7456. Por eso todas las ventanas posteriores excedieron esos umbrales. El criterio «ninguna alarma alta en ningún control» no distingue crecimiento esperado de anomalías adicionales. Esa es una limitación de la política de monitoreo elegida, no un defecto demostrado de PSet 3.

Como control descriptivo se mantuvieron los bins originales y se comparó septiembre contra las 107 filas de septiembre disponibles en la referencia:

| Comparación de septiembre | R_9 PSI | R_173 PSI |
|---|---:|---:|
| Contra referencia pooled completa | 1,4754 | 0,6774 |
| Contra referencia del mismo mes | 0,2024 | 0,1847 |

La reducción respalda la influencia del calendario y la referencia. El tamaño de 107 filas es pequeño y esta comparación usa el mismo período, por lo que no se utiliza para calibrar ni aprobar un cambio operacional. No elimina el posible efecto de cohortes ni el error de muestreo.

## Consecuencia para la siguiente corrección

Se conserva el PSI absoluto contra entrenamiento como evidencia de cambio de los inputs. Para decidir una acción sobre estos contadores se necesita una política temporal apropiada: tasas de acumulación, referencias condicionadas por edad/cohorte o una expectativa aprendida y congelada con historial anterior. No debe restarse una tasa universal a R_173: su comportamiento depende de uso/carga y sus incrementos son heterogéneos. Toda propuesta requiere controles posteriores separados del ajuste y una prueba de que no oculta cambios reales.

La comparación de desempeño maduro debe decidir si esos cambios perjudican al modelo. PSI por sí solo no demuestra ese perjuicio. Las features se mantienen en el modelo y sus alertas diagnósticas siguen visibles. La política vigente impide que estas features sin calibración validada autoricen por sí solas reentrenamiento.

Este análisis no cambia el modelo, la configuración de alertas ni los datos fuente. Artefacto de resultados: [r9_r173_diagnosis.json](r9_r173_diagnosis.json). El alcance es el extracto de monitoreo y el código/memo del entrenamiento, no una auditoría completa de las 100,6 millones de filas.
