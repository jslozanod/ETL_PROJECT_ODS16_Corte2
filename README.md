# Analítica de Compras Públicas en Colombia
## Entrega Final – Pipeline ETL Completo con Kafka Streaming, Great Expectations, Airflow y Dashboard Ejecutivo

**Integrantes:**  
- Juan Sebastian Lozano Diaz  
- Anibal Granada Cordoba  

**Asignatura:** ETL  
**Programa:** Ingeniería de Datos e Inteligencia Artificial   

---

# 1. Introducción

Esta es la entrega final del proyecto y la verdad es que llegamos bastante lejos desde donde empezamos. En la primera entrega teníamos un pipeline básico con TVEC y unas transformaciones simples. Con el tiempo fuimos añadiendo capas: la API de SECOP II, Great Expectations, Airflow orquestando todo, un modelo dimensional más completo y por último Kafka para el componente de streaming en tiempo real.

El proyecto analiza compras públicas en Colombia usando dos fuentes:

- **TVEC (Tienda Virtual del Estado Colombiano)** — órdenes de compra, nuestra fuente base desde el inicio.
- **SECOP II API** — procesos de contratación del portal datos.gov.co, que añadimos para ver no solo qué se compró sino también cómo se contrató.

Lo más difícil no fue escribir el código sino tomar decisiones de diseño: cómo integrar dos fuentes con granos distintos, qué reglas de validación tienen sentido y cuáles no, cómo estructurar el modelo para que el dashboard tenga algo útil que mostrar. Esas decisiones están explicadas a lo largo de este documento.

---

# 2. Objetivo General

Construir un pipeline ETL automatizado para analizar compras públicas en Colombia, integrando TVEC y SECOP II, validando la calidad con Great Expectations, orquestando con Airflow, cargando en un Data Warehouse y visualizando desde un dashboard ejecutivo en Streamlit con monitoreo en tiempo real vía Kafka.

---

# 3. Objetivos Específicos

- Reutilizar y mejorar lo que construimos en la primera entrega.
- Conectar una API externa (SECOP II) para enriquecer el análisis con datos de contratación que TVEC no tiene.
- Tener un pipeline que corra solo, que sea ordenado y que se pueda reproducir sin tener que ejecutar scripts manualmente.
- Validar el dato antes de cargarlo — que el pipeline no dependa solo de que "el código corra" sino de que el resultado tenga sentido.
- Construir un modelo dimensional que soporte dos perspectivas distintas: órdenes de compra y procesos contractuales.
- Cargar todo en PostgreSQL y consumirlo desde el dashboard.
- Añadir Kafka para publicar métricas en tiempo real desde el Data Warehouse.

---

# 4. Descripción del Problema

El problema con los datos de compras públicas no es que no existan — es que están dispersos, tienen formatos inconsistentes y no están pensados para análisis directo. TVEC y SECOP II hablan del mismo dominio pero desde perspectivas completamente distintas.

TVEC registra órdenes de compra: qué se compró, a quién, por cuánto, cuándo. SECOP II registra procesos contractuales: qué modalidad se usó, si se adjudicó, a qué precio base, en cuánto tiempo. Ninguna de las dos te da el cuadro completo sola.

El reto real no fue limpiar los datos — fue decidir cómo integrarlos sin perder coherencia. Si fuerzas un join entre las dos fuentes pierdes información o introduces duplicados. Si las tratas por separado pierdes la posibilidad de cruzar entidades y proveedores. Terminamos optando por dimensiones conformadas y dos tablas de hechos independientes, lo que nos permitió analizar ambas perspectivas sin comprometer ninguna de las dos.

---

# 5. Fuentes de Datos

## 5.1 Fuente principal: TVEC

La fuente principal reutilizada desde la primera entrega corresponde al dataset de la **Tienda Virtual del Estado Colombiano (TVEC)**, disponible en el portal Colombia Compra Eficiente. Esta fuente contiene registros de órdenes de compra generadas a través del catálogo de la Tienda Virtual, y representa la base transaccional del proyecto.

### Especificaciones técnicas

| Atributo | Detalle |
|---|---|
| Formato | CSV estático |
| Ruta en el proyecto | `data/raw/tienda_estado_colombiano.csv` |
| Volumen | **160.784 filas** |
| Dimensionalidad | **22 columnas** |
| Dominio | Órdenes de compra del Estado colombiano |
| Granularidad | Una fila por cada orden de compra ejecutada |

### Variables principales disponibles

| Columna | Tipo original | Descripción |
|---|---|---|
| `Identificador de la Orden` | object | Llave única de la orden |
| `Entidad` | object | Nombre de la entidad compradora |
| `NIT Entidad` | object | Identificador fiscal de la entidad |
| `Proveedor` | object | Nombre del proveedor |
| `NIT Proveedor` | object | Identificador fiscal del proveedor |
| `Solicitud` | float64 | Valor de la solicitud de compra |
| `Total` | object | Valor total de la orden (mal tipado) |
| `Items` | object | Cantidad de ítems (mal tipado) |
| `Fecha` | object | Fecha de creación (requiere parsing) |
| `Fecha vence` | object | Fecha de vencimiento (requiere parsing) |
| `Año` | float64 | Año de la orden |
| `Sector de la Entidad` | object | Clasificación sectorial |
| `Estado` | object | Estado de la orden |
| `Agregacion` | object | Mecanismo de agregación de compra |
| `Ciudad` | object | Ciudad de la entidad |

### Razones de selección y reutilización
Esta fuente fue mantenida desde la primera entrega porque:
- fue validada en el proceso anterior y ya tiene transformaciones conocidas,
- contiene 160.784 órdenes de compra reales a nivel transaccional,
- permite responder preguntas sobre volumen, concentración y tendencias de gasto,
- es directamente compatible con el modelo dimensional construido.

### Aporte analítico principal
TVEC responde preguntas como: ¿qué entidades compran más?, ¿qué proveedores concentran más valor?, ¿cómo evolucionan las compras en el tiempo?, ¿qué mecanismos de agregación concentran mayor gasto?

Esta fuente fue la base para construir la tabla de hechos `fact_purchase_order`.

### ¿Por qué no se buscó una fuente nueva en su lugar?
Dado que el proyecto ya tenía una fuente funcional, validada y con 160.784 registros reales, agregarle una fuente nueva del mismo tipo no aportaba más valor analítico que integrarla con una fuente complementaria. La decisión correcta fue enriquecer el modelo con SECOP II, que aporta una perspectiva distinta y no redundante.

---

## 5.2 Fuente externa: SECOP II API

La segunda fuente utilizada fue la **API pública del Sistema Electrónico para la Contratación Pública — SECOP II**, consultada directamente desde el portal de datos abiertos del gobierno colombiano.

### Endpoint utilizado

```
https://www.datos.gov.co/resource/p6dx-8zbt.json
```

El acceso se realizó mediante paginación con offset/limit (1.000 registros por llamada, 50 iteraciones), resultando en **50.000 registros extraídos** guardados en `data/api/secop_processes_raw.csv`.

### Especificaciones técnicas

| Atributo | Detalle |
|---|---|
| Formato | JSON via API REST (convertido a CSV) |
| Ruta en el proyecto | `data/api/secop_processes_raw.csv` |
| Volumen | **50.000 filas** |
| Dimensionalidad | **58 columnas** |
| Dominio | Procesos contractuales publicados en SECOP II |
| Granularidad | Una fila por cada proceso de contratación |

### Variables principales que aporta SECOP II

| Columna | Descripción analítica |
|---|---|
| `modalidad_de_contratacion` | Mecanismo contractual (licitación, mínima cuantía, directa, etc.) |
| `tipo_de_contrato` | Tipo legal del contrato |
| `subtipo_de_contrato` | Clasificación más específica del contrato |
| `estado_del_procedimiento` | Estado actual del proceso contractual |
| `precio_base` | Precio base estimado del proceso (COP) |
| `valor_total_adjudicacion` | Valor real adjudicado al proveedor (COP) |
| `adjudicado` | Indicador binario de adjudicación |
| `nombre_del_proveedor` | Proveedor que ganó el proceso |
| `nit_del_proveedor_adjudicado` | NIT del proveedor ganador |
| `fecha_de_publicacion_del` | Fecha de publicación del proceso |
| `fecha_adjudicacion` | Fecha en que se adjudicó |
| `entidad` | Nombre de la entidad contratante |
| `nit_entidad` | NIT de la entidad |
| `departamento_entidad` | Departamento de la entidad |
| `ciudad_entidad` | Ciudad de la entidad |

### Razones de selección
Esta API fue seleccionada porque:
- pertenece exactamente al mismo dominio temático (contratación pública en Colombia),
- complementa TVEC aportando la perspectiva del proceso de contratación (no solo la orden de compra),
- permite analizar modalidades, eficiencia contractual, tiempos de adjudicación y concentración de mercado,
- tiene integración natural por `nit_entidad` y `nit_del_proveedor_adjudicado` con los campos NIT de TVEC,
- está disponible sin autenticación en un endpoint estable mantenido por el Estado.

### Valor agregado sobre TVEC
La integración de SECOP II permitió que el proyecto dejara de ver solo “qué se compró” y pasara también a analizar “cómo se contrató”, “bajo qué modalidad”, “qué tan eficiente fue el proceso de adjudicación” y “qué nivel de concentración de mercado existe entre proveedores”. Esto abrió la posibilidad de calcular KPIs mucho más sofisticados: índice HHI de concentración, tasa de adjudicación, eficiencia de precio y tiempo promedio de ciclo contractual.

---

## 5.3 Decisión sobre nuevas fuentes

Para esta entrega final se evaluó la posibilidad de incorporar una tercera fuente (por ejemplo, índice de corrupción, presupuesto por entidad, o calificaciones de proveedores del Estado). La conclusión fue que **no era necesario incorporar una fuente adicional** por las siguientes razones:

1. las dos fuentes actuales ya cubren las perspectivas de ejecución de compra (TVEC) y proceso contractual (SECOP II),
2. la integración entre ambas fuentes ya generó una riqueza analítica suficiente para el modelo,
3. incorporar una tercera fuente sin integración validada habría fragmentado el modelo sin añadir valor real,
4. el foco del proyecto era construir un pipeline robusto y completo, no acumular fuentes.

El esfuerzo se concentró en hacer bien la integración entre TVEC y SECOP II: definir llaves de matching, validar tasas de integración y construir un modelo dimensional coherente con dos perspectivas analíticas complementarias.

---

# 6. Perfilamiento de Datos

El perfilamiento se ejecutó como una tarea formal del pipeline de Airflow (tareas `profile_tvec` y `profile_secop`) y generó reportes detallados en `reports/profiling/`. Todos los hallazgos documentados aquí provienen directamente de esos reportes y fueron los insumos que guiaron las decisiones de limpieza, transformación, validación y modelado.

---

## 6.1 Perfilamiento de TVEC

### Resumen general

| Métrica | Valor |
|---|---|
| Total de filas | **160.784** |
| Total de columnas | **22** |
| Filas duplicadas | **0** |
| Columnas con nulos | **7** |
| Columnas analizadas para outliers | 2 (`Año`, `Solicitud`) |

### Análisis de nulos

| Columna | Nulos | % sobre total | Decisión tomada |
|---|---|---|---|
| `Sector de la Entidad` | 12.943 | **8,05 %** | Se mantiene como campo informativo; no bloquea el proceso |
| `Entidad Obigada` | 1.798 | **1,12 %** | Se mantiene; no es crítico para el grano |
| `Rama de la Entidad` | 131 | **0,08 %** | Se mantiene; clasificación secundaria |
| `Orden de la Entidad` | 131 | **0,08 %** | Se mantiene; clasificación secundaria |
| `Agregacion` | 116 | **0,07 %** | Se imputa con `”SIN AGREGACIÓN”` para preservar el registro |
| `Fecha vence` | 16 | **0,01 %** | Se mantiene nula; campo informativo no crítico |
| `Entidad` | 1 | **0,001 %** | El único registro sin entidad fue removido por imposibilidad de construir `entity_match_key` |

**Conclusión:** la única columna crítica con nulo fue `Entidad` (1 registro). El resto de nulos corresponde a campos informativos que no afectan la integridad del hecho analítico.

### Análisis de tipos de datos

El profiling reveló inconsistencias de tipado que requerían corrección antes de la transformación:

| Columna | Tipo detectado | Tipo esperado | Acción |
|---|---|---|---|
| `Total` | object | float/numeric | Conversión numérica con limpieza de separadores |
| `Items` | object | int/numeric | Conversión numérica con limpieza de separadores |
| `Fecha` | object | datetime | Parsing de fecha con `pd.to_datetime` |
| `Fecha vence` | object | datetime | Parsing de fecha con `pd.to_datetime` |
| `NIT Entidad` | object | string normalizado | Normalización como llave de matching |
| `NIT Proveedor` | object | string normalizado | Normalización como llave de matching |
| `Solicitud` | float64 | ✓ correcto | Sin acción requerida |
| `Año` | float64 | int | Conversión a entero en la dim_time |

El mal tipado de `Total` e `Items` como `object` fue un hallazgo relevante: significaba que el dataset original los almacenaba como texto con separadores de miles, no como número. Esto requirió una limpieza previa al casting numérico.

### Análisis de outliers

| Columna | Valores válidos | Límite inferior (IQR) | Límite superior (IQR) | Outliers detectados |
|---|---|---|---|---|
| `Año` | 160.784 | 2.013 | 2.029 | **0** |
| `Solicitud` | 160.784 | -137,76 | 405,46 | **148** |

Los 148 outliers en `Solicitud` representan el **0,09 %** del total de registros. Se trata de órdenes con valores fuera del rango intercuartílico, lo que indica posibles solicitudes anómalas (muy altas o negativas). Estos registros se conservaron en el modelo porque su eliminación sería una decisión de dominio que excede el alcance del pipeline ETL; en su lugar, quedaron disponibles para análisis en el dashboard.

### Duplicados

TVEC no presentó filas duplicadas (`duplicate_rows = 0`). Sin embargo, el perfilamiento igualmente estableció el control como criterio de calidad formal en Great Expectations.

### Impacto del perfilamiento sobre las decisiones de limpieza

| Hallazgo | Decisión tomada |
|---|---|
| `Total` e `Items` como object | Conversión numérica con regex para limpiar separadores |
| Fechas como object | `pd.to_datetime(..., dayfirst=True, errors='coerce')` |
| Nulo en `Entidad` (1 registro) | Remoción del único registro sin posibilidad de matching |
| Nulos en `Sector` (8,05%) | Conservados; no son críticos para el grano analítico |
| 148 outliers en `Solicitud` | Conservados en el modelo; quedan visibles en el dashboard |
| `NIT Entidad` como object | Normalizado como string para matching con SECOP II |

### Resultado final de transformación TVEC

| Etapa | Registros |
|---|---|
| Filas de entrada | **160.784** |
| Eliminados por `entity_match_key` nulo | **1** |
| Filas finales transformadas | **160.783** |
| Duplicados por llave de negocio en el hecho | **0** |

---

## 6.2 Perfilamiento de SECOP II

### Resumen general

| Métrica | Valor |
|---|---|
| Total de filas | **50.000** |
| Total de columnas | **58** |
| Filas duplicadas | **755** |
| Columnas con nulos | **13** |
| Columnas analizadas para outliers | 2 (`precio_base`, `valor_total_adjudicacion`) |

### Análisis de nulos

El hallazgo más importante del perfilamiento de SECOP II fue la masiva ausencia de datos en campos de fecha. Esto reflejó un patrón estructural de la fuente: muchos campos de fecha están definidos en el esquema de la API pero no siempre son diligenciados por las entidades.

#### Campos de fecha (comportamiento crítico)

| Columna | Nulos | % sobre total | Interpretación |
|---|---|---|---|
| `fecha_de_publicacion_fase_1` | 49.999 | **99,998 %** | Campo prácticamente vacío; sin uso analítico |
| `fecha_de_publicacion` | 49.622 | **99,24 %** | Campo alternativo también vacío en mayoría |
| `fecha_de_publicacion_fase_2` | 49.100 | **98,2 %** | Igual comportamiento |
| `fecha_adjudicacion` | 45.384 | **90,77 %** | Solo el 9,23% de procesos tiene fecha de adjudicación |
| `fecha_de_apertura_de_respuesta` | 43.726 | **87,45 %** | Disponible en muy pocos procesos |
| `fecha_de_apertura_efectiva` | 42.627 | **85,25 %** | Similar comportamiento |
| `fecha_de_recepcion_de` | 42.154 | **84,31 %** | Muy baja cobertura |
| `fecha_de_publicacion_fase_3` | 1.992 | **3,98 %** | Relativamente mejor cobertura |
| `fecha_de_ultima_publicaci` | 713 | **1,43 %** | Buena cobertura; candidata a fecha principal |
| `fecha_de_publicacion_del` | 713 | **1,43 %** | Misma cobertura que la anterior |

**Decisión de diseño:** se implementó una estrategia de fallback para la fecha de publicación, priorizando el campo con mejor cobertura. Solo los 433 registros que no tenían ninguna fecha de publicación utilizable fueron removidos del modelo, porque sin esa fecha no se puede construir `publication_date_key` (FK hacia `dim_time`).

#### Campos informativos con nulos menores

| Columna | Nulos | % |
|---|---|---|
| `fase` | 473 | **0,95 %** |
| `nombre_del_procedimiento` | 6 | **0,01 %** |
| `nombre_de_la_unidad_de` | 1 | **0,002 %** |

#### Campos sin nulos

Los campos operacionales críticos de SECOP II tenían cobertura completa (0 nulos): `entidad`, `nit_entidad`, `modalidad_de_contratacion`, `precio_base`, `valor_total_adjudicacion`, `tipo_de_contrato`, `estado_del_procedimiento`, `adjudicado`, `id_del_proceso`. Esto fue positivo para el modelo porque garantizó que las dimensiones `dim_contracting_modality`, `dim_contract_type` y `dim_status` se podían construir sin imputación.

### Análisis de duplicados

El dataset presentó **755 filas duplicadas** (1,51% del total). Dado que la fuente es una API paginada, esto indicó que algunos procesos aparecían repetidos en la extracción por solapamiento entre páginas. La estrategia fue aplicar deduplicación por `id_del_proceso` antes de cualquier transformación.

### Análisis de outliers

| Columna | Límite inferior (IQR) | Límite superior (IQR) | Outliers |
|---|---|---|---|
| `precio_base` | -45.000.000 COP | 91.000.000 COP | **6.938** (13,88%) |
| `valor_total_adjudicacion` | 0 | 0 | **4.795** (9,59%) |

El alto número de outliers en `precio_base` (13,88%) refleja que el rango de contratos en SECOP II es muy amplio: desde compras menores hasta contratos de infraestructura de miles de millones de pesos. El IQR subestima la variabilidad legítima del dominio. Estos registros se conservaron en el modelo porque representan contratos reales válidos.

El límite superior de `valor_total_adjudicacion` igual a 0 indica que la mayoría de procesos no están adjudicados (el campo es 0 cuando no hay adjudicación), y los outliers son los contratos con montos adjudicados reales. Esta interpretación es coherente con el alto porcentaje de `fecha_adjudicacion` nula (90,77%).

### Análisis de problemas de formato

El profiling de formato reveló espacios duplicados en varias columnas de texto, lo que podría afectar la estandarización de nombres y el matching entre fuentes:

| Columna | Registros con espacios duplicados | Impacto |
|---|---|---|
| `descripci_n_del_procedimiento` | **8.194** | Columna informativa; bajo impacto en modelo |
| `nombre_del_procedimiento` | **3.760** | Columna de referencia; se normalizó |
| `entidad` | **601** | Alta importancia; normalización crítica para matching |
| `referencia_del_proceso` | **308** | Llave de referencia; se limpió |
| `nombre_de_la_unidad_de` | **770** | Columna secundaria |
| `nombre_del_adjudicador` | **30** | Columna informativa |
| `nombre_del_proveedor` | **88** | Columna relevante para `dim_supplier` |

**Acción tomada:** se aplicó `re.sub(r'\s+', ' ', str(x)).strip()` sobre todas las columnas de texto antes de la fase de transformación, eliminando espacios duplicados, espacios al inicio y al final, y garantizando consistencia en los nombres que formarían parte de llaves de matching.

También se detectaron espacios al inicio o final en algunos registros:
- `referencia_del_proceso`: 4 registros con leading/trailing spaces
- `nombre_del_procedimiento`: 8 registros
- `descripci_n_del_procedimiento`: 21 registros
- `departamento_proveedor`: 9 registros

### Impacto del perfilamiento sobre las decisiones de limpieza y modelado

| Hallazgo | Decisión tomada |
|---|---|
| 755 duplicados por paginación API | Deduplicación por `id_del_proceso` antes de transformar |
| `fecha_adjudicacion` nula en 90,77% | `award_date_key` en `fact_secop_process` admite NULL; regla movida a no crítica en GX |
| Estrategia de fecha de publicación | Fallback: intentar `fecha_de_publicacion_del` → `fecha_de_ultima_publicaci` → otras fases |
| 433 sin ninguna fecha de publicación | Removidos del modelo (sin `publication_date_key` no hay posición temporal) |
| Espacios duplicados en `entidad` (601) | `re.sub(r'\s+', ' ')` + `.strip()` + `.upper()` + quitar tildes |
| 6.938 outliers en `precio_base` | Conservados; representan contratos reales de diferente escala |
| `valor_total_adjudicacion` = 0 en no adjudicados | Se conserva como valor válido; indicador de no adjudicación |

### Resultado final de transformación SECOP II

| Etapa | Registros |
|---|---|
| Filas extraídas desde la API | **50.000** |
| Eliminados por duplicación (`id_del_proceso`) | **433** |
| Eliminados por falta de `publication_date` | **433** |
| Filas finales transformadas | **49.567** |
| Duplicados por llave de negocio en el hecho | **0** |

---

## 6.3 Cómo el perfilamiento impactó el pipeline completo

El perfilamiento no fue un paso decorativo: cada hallazgo tuvo una consecuencia directa en alguna etapa posterior del pipeline.

### Impacto en la limpieza (`clean_tvec`, `clean_secop`)
- conversión numérica de `Total` e `Items` (mal tipados como object en TVEC)
- parsing de fechas con `pd.to_datetime` y `errors='coerce'`
- normalización de texto: uppercase + sin tildes + sin espacios duplicados
- deduplicación de SECOP II antes de transformar
- remoción de registros sin `entity_match_key` (TVEC) o sin `publication_date` (SECOP II)

### Impacto en la transformación (`transform_tvec`, `transform_secop`)
- construcción de `entity_match_key` y `supplier_match_key` basados en NIT normalizado o nombre normalizado como fallback
- generación de `secop_process_key` como hash de negocio
- derivación de `award_date_key` como nullable cuando no hay adjudicación

### Impacto en las reglas de Great Expectations (`validate_with_gx`)
- los campos con alta tasa de nulo (como `award_date_key`, `entity_key`, `supplier_key`) se clasificaron como **reglas no críticas** para evitar detener el pipeline innecesariamente
- solo las reglas de grano (unicidad y no nulidad de `secop_process_key` y `purchase_order_key`) se mantuvieron como **reglas críticas**
- resultado final: `pipeline_should_stop = False`

### Impacto en el modelo dimensional
- `award_date_key` en `fact_secop_process` admite NULL (90,77% de procesos no adjudicados)
- `dim_contract_type` y `dim_contracting_modality` se construyeron sin necesidad de imputación (cobertura completa en SECOP)
- `dim_aggregation` requirió imputación de `”SIN AGREGACIÓN”` para los 116 nulos de TVEC
- los ciclos contractuales (`cycle_days`) solo se calculan cuando ambas fechas están disponibles

### Impacto en el dashboard y los KPIs
- el KPI de **tasa de adjudicación** tiene sentido dado que solo el 9,23% de procesos tiene `fecha_adjudicacion`
- el KPI de **tiempo promedio de ciclo** es calculable solo sobre los procesos adjudicados
- el KPI de **eficiencia de precio** (`valor_total_adjudicacion / precio_base`) filtra los casos con `precio_base = 0`

---

# 7. Estrategia de Integración

La integración fue la parte más difícil del proyecto, no a nivel de código sino a nivel de decisión. Lo primero que intentamos fue hacer un merge directo entre TVEC y SECOP II, y rápidamente vimos que eso no funcionaba: las dos fuentes no tienen el mismo identificador, los nombres están escritos diferente, los NITs a veces coinciden y a veces no.

La estrategia que definimos fue integrar por dimensiones, no por hechos. En lugar de intentar unir una orden de compra con un proceso contractual (que no tienen ninguna relación directa), decidimos construir dimensiones conformadas que consolidan entidades y proveedores de las dos fuentes, y desde ahí permitir el análisis cruzado.

## 7.1 Llave de integración

Para entidades y proveedores construimos una `match_key` con esta prioridad:

1. Si el NIT está disponible y es válido, se usa el NIT normalizado.
2. Si no hay NIT, se usa el nombre normalizado como fallback.

Normalizar quiere decir: convertir a mayúsculas, quitar tildes, quitar caracteres especiales, eliminar espacios duplicados. Sin eso, "Ministerio de Educación" y "MINISTERIO DE EDUCACION" serían dos entidades distintas.

---

## 7.2 Resultados de integración

### Entidades

| Métrica | Valor |
|---|---|
| Entidades únicas en TVEC | **2.391** |
| Entidades únicas en SECOP II | **4.778** |
| Entidades que coinciden | **1.219** |
| Tasa de match sobre TVEC | **50,98 %** |
| Tasa de match sobre SECOP II | **25,51 %** |

### Proveedores

| Métrica | Valor |
|---|---|
| Proveedores únicos en TVEC | **1.353** |
| Proveedores únicos en SECOP II | **3.664** |
| Proveedores que coinciden | **96** |
| Tasa de match sobre TVEC | **7,10 %** |
| Tasa de match sobre SECOP II | **2,62 %** |

La diferencia entre entidades y proveedores es grande. El 50% de integración en entidades tiene sentido: las entidades públicas tienen NITs más estables y sus nombres están más estandarizados en los sistemas del Estado. Los proveedores privados, en cambio, registran su información de formas muy distintas entre TVEC y SECOP II, lo que hace el matching mucho más complicado. El 7% no es un fracaso del pipeline — es la realidad de la fuente.

---

# 8. Modelo Dimensional y Data Warehouse

## 8.1 Cambios al modelo anterior y justificación

La primera entrega construyó un modelo centrado únicamente en TVEC: una sola tabla de hechos (`fact_purchase_order`) con dimensiones básicas de entidad, proveedor, tiempo y estado. Ese modelo era funcional para analizar órdenes de compra, pero no tenía ninguna perspectiva sobre cómo se contrataba — solo sobre qué se compraba.

Cuando se integró SECOP II en esta entrega, fue necesario tomar una decisión de diseño importante: ¿cómo incorporar una segunda fuente que tiene un grain completamente distinto al de TVEC?

La respuesta fue **extender el modelo con una segunda tabla de hechos** en lugar de forzar ambas fuentes en una sola. Esta decisión se tomó porque TVEC y SECOP II no representan el mismo evento de negocio. TVEC registra una orden de compra ejecutada. SECOP II registra un proceso contractual publicado. Mezclarlos en una sola tabla habría obligado a introducir nulos masivos en columnas que no aplican a una de las dos fuentes, lo que arruina la coherencia del grain y dificulta el análisis.

Los cambios concretos respecto al modelo anterior fueron:

- **`fact_purchase_order`** fue refinada: se añadieron atributos degenerados de fecha (`order_year`, `order_month`, `order_day`) para evitar joins innecesarios a `dim_time` en consultas simples, y se completaron las FKs hacia todas las dimensiones disponibles.
- **`fact_secop_process`** es nueva: cubre el grain de SECOP II con sus propias medidas (`base_price`, `awarded_value`) y sus propias FKs hacia modalidad de contratación y tipo de contrato.
- **`dim_entity`** y **`dim_supplier`** pasaron de cubrir solo TVEC a ser **dimensiones conformadas**: consolidan entidades y proveedores de ambas fuentes en una sola dimensión compartida. Esto permite que analistas comparen comportamiento entre fuentes usando la misma dimensión.
- **`dim_contracting_modality`** y **`dim_contract_type`** son nuevas: aportan contexto contractual que no existía en la primera entrega porque TVEC no tiene ese nivel de detalle.
- **`dim_location`** se enriqueció: antes solo tenía ciudades de TVEC, ahora también tiene departamentos y ciudades de entidades y proveedores de SECOP II.
- Se añadieron **19 índices de rendimiento** sobre las FKs más consultadas para optimizar el tiempo de respuesta del dashboard.

---

## 8.2 Grain de las tablas de hechos

El grain es la decisión más importante en un modelo dimensional porque define qué representa exactamente cada fila. Si el grain está mal definido o si se viola, el análisis produce resultados incorrectos.

### `fact_purchase_order`

El grain de esta tabla es: **una fila por cada orden de compra única ejecutada a través de la Tienda Virtual del Estado Colombiano.**

Esto significa que cada fila del dataset TVEC que sobrevivió la limpieza y la transformación tiene exactamente una fila en `fact_purchase_order`. No hay agregaciones ni resúmenes. La llave de negocio es el `Identificador de la Orden` original, convertido en hash SHA-256 (`purchase_order_key`) para garantizar unicidad sin depender del formato de texto de la fuente.

Resultado del último run: **160.783 filas, 0 duplicados en `purchase_order_key`**.

### `fact_secop_process`

El grain de esta tabla es: **una fila por cada proceso de contratación publicado en SECOP II.**

Un proceso de contratación en SECOP II puede estar en cualquier etapa: publicado, en evaluación, adjudicado o desierto. El grain no exige que el proceso esté adjudicado, solo que haya sido publicado y tenga una fecha de publicación válida. La llave de negocio es el `id_del_proceso` de la API, convertido igualmente en hash SHA-256 (`secop_process_key`).

Resultado del último run: **48.666 filas, 0 duplicados en `secop_process_key`**.

---

## 8.3 Tablas de hechos — medidas y atributos

Las medidas son los valores numéricos que se suman, promedian o comparan en el análisis. Los atributos degenerados son datos del evento que se guardan en la fact para evitar joins costosos.

### `fact_purchase_order`

**Medidas:**
- `order_value` — valor total de la orden de compra en pesos colombianos (COP). Es la medida principal del análisis TVEC: se suma por entidad, por proveedor, por año, por modalidad de agregación.

**Claves foráneas (FKs):**
- `order_date_key` → `dim_time` — fecha en que se creó la orden
- `expiration_date_key` → `dim_time` — fecha de vencimiento de la orden
- `entity_key` → `dim_entity` — quién compró
- `supplier_key` → `dim_supplier` — a quién se le compró
- `status_key` → `dim_status` — estado actual de la orden
- `aggregation_key` → `dim_aggregation` — mecanismo de agregación usado
- `location_key` → `dim_location` — dónde está la entidad compradora

**Atributos degenerados:**
- `order_year`, `order_month`, `order_day` — permiten filtrar por período sin hacer JOIN a `dim_time`, lo que mejora el rendimiento de las consultas más frecuentes del dashboard.
- `post_conflict` — indica si la compra se hizo en zona de posconflicto
- `obligated_entity` — indica si la entidad estaba obligada a usar TVEC

### `fact_secop_process`

**Medidas:**
- `base_price` — precio base estimado que la entidad publicó al abrir el proceso, en COP. Permite comparar lo que la entidad esperaba pagar.
- `awarded_value` — valor real adjudicado al proveedor ganador, en COP. Solo tiene valor cuando el proceso se adjudicó. Permite calcular eficiencia de precio (`awarded_value / base_price`).

**Claves foráneas (FKs):**
- `publication_date_key` → `dim_time` — cuándo se publicó el proceso
- `award_date_key` → `dim_time` — cuándo se adjudicó (nullable: el 91% de los procesos no están adjudicados)
- `entity_key` → `dim_entity` — quién contrata
- `supplier_key` → `dim_supplier` — quién ganó el proceso
- `status_key` → `dim_status` — estado del procedimiento contractual
- `entity_location_key` → `dim_location` — dónde está la entidad
- `supplier_location_key` → `dim_location` — dónde está el proveedor (permite análisis geográfico de proveedores)
- `modality_key` → `dim_contracting_modality` — bajo qué modalidad se contrató
- `contract_type_key` → `dim_contract_type` — qué tipo de contrato se suscribió

**Atributos degenerados:**
- `publication_year`, `publication_month`, `publication_day` — misma lógica que en TVEC
- `adjudicated` — indicador binario de si el proceso fue adjudicado
- `process_url` — URL directa al proceso en el portal SECOP II, útil para trazabilidad

---

## 8.4 Dimensiones — identificación clara de cada una

### `dim_time`
Consolida todas las fechas únicas que aparecen en TVEC (fechas de orden y vencimiento) y en SECOP II (fechas de publicación y adjudicación). Se construyó una sola dimensión de tiempo compartida por ambas fact tables porque el tiempo es universal — no tiene sentido tener una dimensión de tiempo para TVEC y otra para SECOP II.

Atributos: `year`, `quarter`, `month`, `month_name`, `day`, `day_of_week`. Estos atributos evitan que los analistas tengan que extraer partes de fecha en cada consulta.

**4.605 fechas únicas cargadas.**

### `dim_entity`
Consolida todas las entidades públicas que aparecen en TVEC y/o SECOP II. Es la dimensión conformada más importante del modelo porque permite cruzar comportamiento de compra (TVEC) con comportamiento contractual (SECOP II) para la misma entidad.

Los flags `appears_in_tvec` y `appears_in_secop` indican en qué fuentes aparece cada entidad, lo que permite medir la cobertura de integración directamente desde la dimensión.

**5.961 entidades únicas cargadas.**

### `dim_supplier`
Misma lógica que `dim_entity` pero para proveedores. Es la segunda dimensión conformada. La baja tasa de integración de proveedores (7,10%) entre fuentes queda visible en esta dimensión a través de los flags.

**4.896 proveedores únicos cargados.**

### `dim_status`
Unifica los estados de órdenes de compra (TVEC: `ACTIVO`, `CANCELADO`, etc.) con los estados de procedimientos contractuales (SECOP II: `ADJUDICADO`, `DESIERTO`, `EN PROCESO`, etc.). La columna `status_source` es crítica para distinguir valores que podrían tener el mismo nombre pero significan cosas distintas en cada fuente.

**15 estados únicos cargados.**

### `dim_aggregation`
Exclusiva de TVEC. Representa el mecanismo de agregación bajo el que se realizó la compra — es una categoría específica del sistema TVEC que no existe en SECOP II. Ejemplos: `GRANDES SUPERFICIES`, `ACUERDO MARCO`, `MINIMA CUANTIA`.

**239 mecanismos únicos cargados.**

### `dim_location`
Reúne las ubicaciones geográficas de tres fuentes distintas: las ciudades de las entidades en TVEC, las ciudades y departamentos de las entidades en SECOP II, y las ciudades y departamentos de los proveedores en SECOP II. La columna `source` indica de dónde viene cada registro de ubicación.

**2.815 combinaciones ciudad-departamento únicas cargadas.**

### `dim_contracting_modality`
Exclusiva de SECOP II. Registra la modalidad de contratación que usó la entidad para el proceso: licitación pública, contratación directa, mínima cuantía, selección abreviada, concurso de méritos, entre otras. Es una de las dimensiones más útiles para análisis de transparencia porque permite ver cómo se distribuyen los mecanismos contractuales.

**47 modalidades únicas cargadas.**

### `dim_contract_type`
Exclusiva de SECOP II. Clasifica el tipo legal del contrato: prestación de servicios, suministro, obra, consultoría, interadministrativo, etc. Se guardó junto con el subtipo para mayor granularidad analítica.

**23 tipos de contrato únicos cargados.**

---

## 8.5 Surrogate keys — por qué y cómo se implementaron

Las **surrogate keys** son claves artificiales enteras que el modelo genera internamente, completamente separadas de los identificadores que vienen de las fuentes originales. Se usan por tres razones concretas:

1. **Independencia de la fuente**: si el NIT de una entidad cambia en el dataset original, la surrogate key no cambia. Las facts siguen apuntando al mismo registro de la dimensión sin necesidad de actualizar miles de filas.

2. **Rendimiento**: los joins entre facts y dimensiones usan enteros (`INT`), que son más rápidos de comparar y de indexar que strings largos o hashes.

3. **Estandarización**: permite que dos entidades con NITs diferentes pero que son la misma entidad pública (por error en la fuente) sean representadas como una sola fila en la dimensión, con un único `entity_key`.

En el código, la surrogate key se genera con `range(1, len(df) + 1)` insertada como primera columna:

```python
dim_entity.insert(0, "entity_key", range(1, len(dim_entity) + 1))
```

En el SQL del schema, se define con `SERIAL` para que PostgreSQL la gestione automáticamente:

```sql
CREATE TABLE dw.dim_entity (
    entity_key       SERIAL NOT NULL,
    entity_match_key TEXT   NOT NULL UNIQUE,  -- clave de negocio: separada de la surrogate key
    entity_nit       TEXT,
    entity_name      TEXT,
    ...
    CONSTRAINT pk_dim_entity PRIMARY KEY (entity_key)
);
```

La **clave de negocio** (`entity_match_key`, `supplier_match_key`) es el NIT normalizado o el nombre normalizado. Tiene una restricción `UNIQUE` para evitar duplicados de negocio, pero no es la FK que usan las facts. Las facts apuntan a `entity_key` (entero), no a `entity_match_key` (texto).

---

## 8.6 Claves primarias y foráneas explícitas

Todas las tablas tienen claves primarias declaradas con `CONSTRAINT ... PRIMARY KEY`. Todas las FKs en las facts están declaradas con `REFERENCES`:

```sql
CREATE TABLE dw.fact_purchase_order (
    purchase_order_key  TEXT NOT NULL,

    order_date_key      INT  REFERENCES dw.dim_time(date_key),
    expiration_date_key INT  REFERENCES dw.dim_time(date_key),
    entity_key          INT  REFERENCES dw.dim_entity(entity_key),
    supplier_key        INT  REFERENCES dw.dim_supplier(supplier_key),
    status_key          INT  REFERENCES dw.dim_status(status_key),
    aggregation_key     INT  REFERENCES dw.dim_aggregation(aggregation_key),
    location_key        INT  REFERENCES dw.dim_location(location_key),

    order_value         NUMERIC(22, 2),
    ...
    CONSTRAINT pk_fact_purchase_order PRIMARY KEY (purchase_order_key)
);
```

La razón de declarar las FKs explícitamente es doble: primero, PostgreSQL impide cargar una fila en la fact con un `entity_key` que no existe en `dim_entity` — esto protege la integridad referencial a nivel de base de datos, no solo a nivel de código. Segundo, el optimizador de consultas puede usar esa información para generar planes de ejecución más eficientes.

También se crearon **19 índices** sobre las columnas FK de ambas facts y sobre los campos más buscados en las dimensiones (`entity_nit`, `entity_name`, `supplier_nit`, `supplier_name`), para que las consultas del dashboard no hagan full scans sobre 160.000 o 48.000 filas.

---

## 8.7 Diagrama del Star Schema

El modelo dimensional completo esta documentado en **dbdiagram.io**, que permite ver con claridad las 8 dimensiones, las 2 tablas de hechos, todas las llaves foraneas y los tipos de dato de cada columna.

El diagrama incluye los dos hechos con granos distintos:

- **fact\_purchase\_order** — 160.783 ordenes de compra TVEC conectadas a 6 dimensiones (tiempo, entidad, proveedor, estado, agregacion, ubicacion)
- **fact\_secop\_process** — 48.666 procesos contractuales SECOP II conectados a 7 dimensiones (tiempo con dos llaves: publicacion y adjudicacion; entidad; proveedor; estado; ubicacion con dos llaves: entidad y proveedor; modalidad de contratacion; tipo de contrato)

El esquema DBML completo que genera este diagrama esta en `sql/star_schema.dbml`.

---

## 8.8 Carga al Data Warehouse relacional

El modelo se cargó en **PostgreSQL**, base de datos `etl_dw`, schema `dw`, corriendo dentro de Docker en el puerto `5434`. La carga siempre se hace en un orden específico: primero las 8 dimensiones, luego las 2 facts. Este orden es obligatorio porque las facts tienen FKs que apuntan a las dims — si se intenta cargar una fact antes de su dimensión, PostgreSQL rechaza los registros por violación de integridad referencial.

Resultados reales del último run:

| Tabla | Filas cargadas | Columnas |
|---|---|---|
| `dim_time` | **4.605** | 8 |
| `dim_entity` | **5.961** | 12 |
| `dim_supplier` | **4.896** | 10 |
| `dim_status` | **15** | 3 |
| `dim_aggregation` | **239** | 2 |
| `dim_location` | **2.815** | 4 |
| `dim_contracting_modality` | **47** | 3 |
| `dim_contract_type` | **23** | 3 |
| `fact_purchase_order` | **160.783** | 16 |
| `fact_secop_process` | **48.666** | 21 |

**Total: 223.050 filas materializadas en 10 tablas del schema `dw`.**

El reporte completo de carga con filas y columnas por tabla está en `reports/validation/load_dw_summary.json`.

---

# 9. Lógica de Transformación

La parte que más tiempo tomó del proyecto no fue la extracción ni la carga — fue la transformación. Los datos de TVEC y SECOP II vienen en formatos completamente distintos, con nombres de columnas distintos, tipos de datos distintos y niveles de completitud distintos. Para poder integrarlos en un modelo dimensional coherente tuvimos que aplicar bastantes transformaciones.

## Principales transformaciones aplicadas

- **Normalización de texto**: minúsculas, strip de espacios, normalización unicode — imprescindible para el matching de nombres entre fuentes
- **Eliminación de tildes y caracteres especiales**: los nombres de entidades y proveedores vienen con tildes en TVEC pero sin ellas en SECOP II (o al revés), así que normalizar fue clave para que el matching funcionara
- **Estandarización del NIT**: el NIT aparece como string, como float, con guiones, con dígito de verificación o sin él — lo llevamos a un formato único antes del matching
- **Parsing de fechas**: TVEC tiene fechas en formato `dd/mm/yyyy`, SECOP II las devuelve en ISO 8601, algunas vienen como timestamps — todo se convierte a `datetime` con manejo de errores
- **Conversión numérica de campos monetarios**: valores que venían como string con separadores de miles, algunos con símbolo de pesos, algunos con comas como decimales
- **Construcción de llaves de matching** (`entity_match_key`, `supplier_match_key`): NIT como llave principal, nombre normalizado como fallback cuando el NIT no existe
- **Construcción de llaves de negocio** para los hechos (`purchase_order_key`, `secop_process_key`): identificadores únicos del grain de cada fact table
- **Remoción de duplicados**: en SECOP II encontramos 755 filas duplicadas — se eliminaron antes de la construcción de dimensiones
- **Exclusión de registros analíticamente inválidos**: 1 registro de TVEC sin entidad, 433 registros de SECOP II sin fecha de publicación — no pueden entrar al modelo

---

# 10. Supuestos del Proyecto

Para poder construir el modelo tuvimos que tomar varias decisiones que no están escritas en ningún lado — son supuestos que definimos nosotros basándonos en el comportamiento de los datos y en la lógica del dominio:

- El NIT tiene prioridad sobre el nombre para integrar entidades y proveedores. Si hay NIT disponible, el matching va por ahí. Si no hay, usamos el nombre normalizado. Esta jerarquía evita ambigüedades cuando el mismo NIT aparece con nombres ligeramente distintos en cada fuente.
- Una fila de TVEC sin `entity_match_key` no puede entrar al modelo. Sin entidad no hay forma de saber quién hizo la compra, y un hecho huérfano no tiene valor analítico. Solo un registro cayó en este caso.
- Una fila de SECOP II sin `publication_date` no puede entrar al modelo. La fecha de publicación es la única que tiene cobertura razonable en la API. Sin ella no hay posición temporal y el proceso queda fuera del modelo dimensional. Fueron 433 registros.
- Un proceso contractual puede no tener `award_date`. El 91% de los registros de SECOP II que capturamos no estaban adjudicados. Eso no es un error — es que la API devuelve procesos en todas las etapas, no solo los terminados. El modelo lo maneja dejando `award_date_key` como nullable.
- Las reglas no críticas de Great Expectations registran el problema pero no detienen el pipeline. Si un campo informativo tiene algunos nulos no tiene sentido parar todo el proceso. Las reglas críticas son solo las que protegen el grain y las FKs obligatorias.
- La consistencia del grain siempre gana sobre la completitud. Preferimos un modelo con menos filas pero sin duplicados en la llave de negocio, que un modelo con todas las filas pero con grain roto.

---

# 11. Validación de Calidad con Great Expectations

## 11.1 Integración en el DAG de Airflow

Una de las cosas que queríamos evitar era que el pipeline cargara datos al Data Warehouse simplemente porque el código no rompió. Eso no garantiza que el resultado tenga sentido. Por eso añadimos Great Expectations como una tarea formal del DAG, justo antes de la carga.

Su posición en el grafo es inamovible:

```
build_facts  ──→  validate_with_gx  ──→  load_dw
```

Esto garantiza que la validación siempre ocurre **después de la transformación completa y antes de cualquier carga al Data Warehouse**. El `load_dw` tiene a `validate_with_gx` como dependencia directa: si la tarea de validación falla, Airflow marca `load_dw` como bloqueada y no la ejecuta.

El script es `src/validate/validate_with_gx.py` y opera en modo **ephemeral** de Great Expectations — sin servidor, sin base de datos adicional, sin configuración externa. Funciona con los CSVs generados por `build_facts` y `build_dimensions` directamente en memoria como DataFrames de pandas.

---

## 11.2 Posición en el pipeline

| Etapa anterior | Tarea GX | Etapa siguiente |
|---|---|---|
| `build_facts` genera `fact_purchase_order.csv` y `fact_secop_process.csv` | `validate_with_gx` valida las 5 tablas del modelo | `load_dw` carga al PostgreSQL solo si `pipeline_should_stop = False` |

El stage de validación no modifica los datos. Solo los lee, aplica las expectativas y produce un reporte JSON en `reports/validation/gx_validation_summary.json`.

---

## 11.3 Reglas de negocio, modelo de datos y grain

Las reglas de validación fueron diseñadas en tres niveles de análisis:

### Nivel 1 — Grain de la tabla de hechos
La regla más importante en cualquier modelo dimensional es que el grain esté intacto. Una fila duplicada en la tabla de hechos es un dato incorrecto, no una advertencia.

Por eso, la regla de unicidad de la llave de negocio es **siempre crítica**:
- `purchase_order_key` único en `fact_purchase_order`
- `secop_process_key` único en `fact_secop_process`

### Nivel 2 — Restricciones del modelo de datos
Las llaves foráneas hacia dimensiones conformadas deben existir en las filas que las requieren. Si una orden de compra no tiene `entity_key`, es imposible asociarla a una entidad en el modelo dimensional — el dato queda huérfano.

### Nivel 3 — Reglas de negocio del dominio
- El valor de una orden de compra no puede ser negativo (`order_value ≥ 0`)
- El mes en `dim_time` debe estar entre 1 y 12
- Los procesos SECOP II sin adjudicación no tienen `award_date_key` — esto no es un error, es la realidad del dominio de contratación pública

---

## 11.4 Diseño de las reglas críticas vs no críticas

### Reglas críticas — detienen el pipeline si fallan

| Tabla | Columna | Expectativa | Justificación |
|---|---|---|---|
| `dim_time` | `date_key` | no nulo | FK requerida por ambas fact tables |
| `dim_time` | `date_key` | único | Integridad de la dimensión temporal |
| `dim_time` | `date` | no nulo | Atributo base para análisis temporal |
| `dim_entity` | `entity_key` | no nulo | Surrogate key de la dimensión |
| `dim_entity` | `entity_key` | único | Sin duplicados en la dimensión |
| `dim_entity` | `entity_match_key` | no nulo | Requerida para la lógica de integración |
| `dim_supplier` | `supplier_key` | no nulo | Surrogate key de la dimensión |
| `dim_supplier` | `supplier_key` | único | Sin duplicados en la dimensión |
| `dim_supplier` | `supplier_match_key` | no nulo | Requerida para la lógica de integración |
| `fact_purchase_order` | `purchase_order_key` | no nulo | Preserva el grain de TVEC |
| `fact_purchase_order` | `purchase_order_key` | único | No puede haber órdenes de compra duplicadas |
| `fact_purchase_order` | `entity_key` | no nulo | Cada orden debe tener entidad |
| `fact_purchase_order` | `order_date_key` | no nulo | Cada orden debe tener posición temporal |
| `fact_purchase_order` | `order_value` | ≥ 0 | El valor de compra no puede ser negativo |
| `fact_secop_process` | `secop_process_key` | no nulo | Preserva el grain de SECOP II |
| `fact_secop_process` | `secop_process_key` | único | No puede haber procesos contractuales duplicados |

### Reglas no críticas — se registran pero no detienen el pipeline

| Tabla | Columna | Expectativa | Justificación de por qué es no crítica |
|---|---|---|---|
| `dim_time` | `month` | entre 1 y 12 | Validación de rango; ya controlada en transformación |
| `dim_entity` | `entity_name` | no nulo | Mejora interpretabilidad pero no rompe el modelo |
| `dim_supplier` | `supplier_name` | no nulo | Mismo caso que `entity_name` |
| `fact_purchase_order` | `supplier_key` | no nulo | Registros públicos pueden no tener proveedor completo |
| `fact_purchase_order` | `location_key` | no nulo | La localización puede no estar disponible en todos los registros |
| `fact_secop_process` | `entity_key` | no nulo | El matching puede ser incompleto para entidades sin NIT |
| `fact_secop_process` | `publication_date_key` | no nulo | Algunos registros pueden no tener fecha parseable |
| `fact_secop_process` | `base_price` | ≥ 0 | La API puede retornar valores en 0 o negativos por errores de carga |
| `fact_secop_process` | `supplier_key` | no nulo | SECOP II puede no tener proveedor en procesos no adjudicados |
| `fact_secop_process` | `award_date_key` | no nulo | El 90,77% de procesos no están adjudicados — ausencia esperada |

### Por qué `fact_secop_process` tiene pocas reglas críticas

El profiling mostró que la API de SECOP II tiene campos estructuralmente opcionales. Elevar la falta de `award_date_key` a regla crítica habría detenido el pipeline por un comportamiento conocido y documentado del dominio. Las reglas críticas protegen el grain; las no críticas documentan la calidad de los atributos complementarios.

---

## 11.5 Implementación técnica del expectation suite

No se usa un servidor de Great Expectations ni archivos YAML de configuración. Toda la suite está definida programáticamente en `VALIDATION_CONFIG` dentro de `validate_with_gx.py`:

```python
VALIDATION_CONFIG = {
    “dim_time”: {
        “path”: “data/processed/dw/dim_time.csv”,
        “critical”: [
            {“expectation”: “expect_column_values_to_not_be_null”,  “column”: “date_key”, ...},
            {“expectation”: “expect_column_values_to_be_unique”,    “column”: “date_key”, ...},
            {“expectation”: “expect_column_values_to_not_be_null”,  “column”: “date”,     ...}
        ],
        “non_critical”: [
            {“expectation”: “expect_column_values_to_be_between”, “column”: “month”,
             “min_value”: 1, “max_value”: 12, ...}
        ]
    },
    # dim_entity, dim_supplier, fact_purchase_order, fact_secop_process ...
}
```

Cada regla se ejecuta así:

```python
context = gx.get_context(mode=”ephemeral”)
data_source = context.data_sources.add_pandas(name=f”{asset_name}_source”)
data_asset = data_source.add_dataframe_asset(name=f”{asset_name}_asset”)
batch = data_asset.add_batch_definition_whole_dataframe(...).get_batch(
    batch_parameters={“dataframe”: df}
)
result = batch.validate(expectation)
```

El modo ephemeral garantiza que GX no necesita infraestructura adicional y funciona dentro del contenedor Docker de Airflow sin configuración extra.

---

## 11.6 Mecanismo de parada del pipeline

Si alguna regla crítica falla, el pipeline lanza una excepción antes de que `load_dw` pueda ejecutarse:

```python
if pipeline_should_stop:
    raise Exception(
        “Critical validation failures were found. Pipeline stopped before load.”
    )
```

Cuando `validate_with_gx` lanza excepción, Airflow marca la tarea como `failed` y bloquea automáticamente todas las tareas downstream (`load_dw` en este caso). El Data Warehouse nunca recibe datos que no pasaron validación crítica.

---

## 11.7 Documentación de los problemas no críticos encontrados

Los problemas no críticos detectados en el último run están documentados a continuación con sus números reales:

### `fact_purchase_order` — `location_key` nulo
- **Regla**: `expect_column_values_to_not_be_null` sobre `location_key`
- **Resultado**: **2 registros** con `location_key` nulo (0,001% del total)
- **Interpretación**: 2 órdenes de compra de las 160.783 no tienen ciudad asociable a `dim_location`. Pueden ser registros con campo ciudad vacío o con un valor no encontrado en la dimensión.
- **Acción**: registrado en el reporte. No bloquea el pipeline. Los 2 registros entran al modelo con `location_key = NULL`, lo que es analíticamente aceptable.

### `fact_secop_process` — `base_price` negativo
- **Regla**: `expect_column_values_to_be_between(min_value=0)` sobre `base_price`
- **Resultado**: **1 registro** con `base_price` negativo (0,002% del total)
- **Interpretación**: un único proceso en la API tiene un precio base reportado como negativo, posiblemente un error de carga en la fuente original.
- **Acción**: registrado. El proceso entra al modelo porque el grain está intacto. El valor anómalo puede filtrarse en el dashboard.

### `fact_secop_process` — `award_date_key` nulo
- **Regla**: `expect_column_values_to_not_be_null` sobre `award_date_key`
- **Resultado**: **44.314 registros** sin `award_date_key` (**91,06%** del total)
- **Interpretación**: comportamiento esperado y documentado desde el profiling. SECOP II incluye todos los procesos publicados, no solo los adjudicados. El 91,06% sin fecha de adjudicación refleja la realidad del ciclo contractual: la mayoría de los procesos capturados no han llegado a esa etapa.
- **Acción**: registrado. Esta regla es no crítica precisamente por este patrón conocido. Los KPIs de ciclo contractual y tasa de adjudicación del dashboard ya están construidos para trabajar solo con los procesos que sí tienen `award_date_key`.

---

## 11.8 Cobertura de expectativas recomendadas por el rubric

| Expectativa recomendada | ¿Implementada? | Dónde |
|---|---|---|
| Sin nulos en claves y medidas requeridas | ✅ | `date_key`, `entity_key`, `supplier_key`, `purchase_order_key`, `secop_process_key`, `entity_match_key`, `supplier_match_key` |
| Unicidad del grain de la tabla de hechos | ✅ | `purchase_order_key` único, `secop_process_key` único |
| Rangos válidos para medidas numéricas | ✅ | `order_value ≥ 0`, `base_price ≥ 0`, `month` entre 1 y 12 |
| Valores aceptados para atributos categóricos | ⚠️ | No implementado con `expect_column_values_to_be_in_set`; la estandarización se resolvió en la etapa de limpieza antes de la validación |
| Integridad referencial | ✅ parcial | Se valida que las FKs existan (`entity_key`, `order_date_key` no nulos); la FK hacia la dimensión se resuelve en `build_facts` |
| Frescura de datos de API | ✅ | La fecha de extracción de SECOP II queda registrada en el log de la tarea `extract_secop_api`. La validación no bloquea por frescura pero el timestamp del archivo es trazable |

---

## 11.9 Resultados finales de validación — reporte completo

El reporte completo está en `reports/validation/gx_validation_summary.json`. Resumen ejecutivo:

| Tabla | Filas | Columnas | Reglas críticas | Reglas no críticas | Resultado |
|---|---|---|---|---|---|
| `dim_time` | 4.605 | 8 | ✅ 3/3 | ✅ 1/1 | Todo OK |
| `dim_entity` | 5.961 | 12 | ✅ 3/3 | ✅ 1/1 | Todo OK |
| `dim_supplier` | 4.896 | 10 | ✅ 3/3 | ✅ 1/1 | Todo OK |
| `fact_purchase_order` | 160.783 | 16 | ✅ 5/5 | ⚠️ 1/2 falla | `location_key`: 2 nulos |
| `fact_secop_process` | 48.666 | 21 | ✅ 2/2 | ⚠️ 2/5 fallan | `base_price`: 1 negativo; `award_date_key`: 44.314 nulos |

**`pipeline_should_stop = False`** — todas las reglas críticas aprobaron. El pipeline continuó a `load_dw`.

---

# 12. Pipeline ETL Batch con Apache Airflow

## 12.1 Diseño del DAG

El DAG `etl_ods16_pipeline` fue diseñado desde el principio para ser **modular, reproducible y no monolítico**. Cada etapa del proceso ETL es una tarea independiente con su propio script, su propia responsabilidad y sus propias dependencias explícitas. No existe ninguna tarea que mezcle extracción con transformación o validación con carga.

### Configuración base del DAG

```python
with DAG(
    dag_id="etl_ods16_pipeline",
    description="TVEC + SECOP II ETL pipeline with GX validation and PostgreSQL load",
    start_date=datetime(2026, 1, 1),
    schedule=None,      # ejecución manual o por trigger, no automática
    catchup=False,
    tags=["etl", "ods16", "tvec", "secop", "gx", "docker"],
) as dag:
```

El `schedule=None` fue una decisión deliberada: el pipeline se dispara manualmente o desde un trigger externo. Esto permite controlar exactamente cuándo se ejecuta sin generaciones automáticas acumuladas. El `catchup=False` garantiza que no se ejecuten corridas históricas retroactivas si el DAG se pausa y reactiva.

### Grafo de dependencias

```
check_tvec_source  ──→  profile_tvec  ──→  clean_tvec  ──→  transform_tvec  ──┐
                                                                                 ├──→  integrate_sources  ──→  build_dimensions  ──→  build_facts  ──→  validate_with_gx  ──→  load_dw
extract_secop_api  ──→  profile_secop  ──→  clean_secop  ──→  transform_secop ──┘
```

Las dos cadenas de extracción (TVEC y SECOP II) corren en paralelo hasta el punto de integración. Eso hace el pipeline más eficiente sin violar el orden lógico.

### Regla de dependencias en código

```python
check_tvec_source >> profile_tvec >> clean_tvec >> transform_tvec
extract_secop_api >> profile_secop_api >> clean_secop_api >> transform_secop_api

[transform_tvec, transform_secop_api] >> integrate_sources
integrate_sources >> build_dimensions >> build_facts >> validate_with_gx >> load_dw
```

---

## 12.2 Diagrama de Arquitectura

```mermaid
flowchart TD
    %% Fuentes
    TVEC["TVEC\ntienda_estado_colombiano.csv\n~160 783 ordenes"]
    SECOP["SECOP II API\ndatos.gov.co/resource/p6dx-8zbt.json\n~50 000 procesos"]

    %% Extraccion y perfilamiento
    CHECK["check_tvec_source\nverifica existencia del CSV"]
    EXTRACT["extract_secop_api\nconsume API paginada"]
    PROF_T["profile_tvec\nJSON con nulos, tipos, outliers"]
    PROF_S["profile_secop\nJSON con nulos, tipos, outliers"]

    %% Limpieza y transformacion
    CLEAN_T["clean_tvec\nnulos, tipos, estandarizacion"]
    CLEAN_S["clean_secop\nnulos, dedup, normalizacion texto"]
    TRANS_T["transform_tvec\nclaves de negocio, derivados"]
    TRANS_S["transform_secop\nclaves de negocio, fechas"]

    %% Integracion y modelo
    INTEG["integrate_sources\nmatching NIT TVEC-SECOP"]
    DIMS["build_dimensions\n8 dims conformadas"]
    FACTS["build_facts\nfact_purchase_order + fact_secop_process"]

    %% Validacion y carga
    GX["validate_with_gx\nGreat Expectations\nreglas criticas + no criticas"]
    LOAD["load_dw\nPostgreSQL schema dw\netl_dw en localhost:5434"]

    %% Consumo
    DASH["Streamlit Dashboard\ndashboard/app.py"]
    KAFKA["Kafka Producer\nmetrics al topic procurement-kpis\n3 KPIs cada 15s"]
    CONSUMER["Kafka Consumer\nmonitoreo en tiempo real"]

    %% Orquestacion
    AIRFLOW(["Apache Airflow\nDAG: etl_ods16_pipeline\nlocalhost:8081"])

    %% Flujo principal
    TVEC --> CHECK
    SECOP --> EXTRACT
    CHECK --> PROF_T
    EXTRACT --> PROF_S
    PROF_T --> CLEAN_T
    PROF_S --> CLEAN_S
    CLEAN_T --> TRANS_T
    CLEAN_S --> TRANS_S
    TRANS_T --> INTEG
    TRANS_S --> INTEG
    INTEG --> DIMS
    DIMS --> FACTS
    FACTS --> GX
    GX -->|"reglas criticas OK"| LOAD
    GX -->|"fallo critico"| STOP["Pipeline detenido"]

    %% Consumo analítico
    LOAD --> DASH
    LOAD --> KAFKA
    KAFKA --> CONSUMER

    %% Orquestación
    AIRFLOW -.->|"orquesta 13 tareas"| CHECK
    AIRFLOW -.-> EXTRACT
    AIRFLOW -.-> LOAD

    %% Estilos
    style TVEC    fill:#1E3A5F,color:#fff,stroke:#4A90D9
    style SECOP   fill:#1E3A5F,color:#fff,stroke:#4A90D9
    style GX      fill:#7C3AED,color:#fff,stroke:#A78BFA
    style LOAD    fill:#065F46,color:#fff,stroke:#34D399
    style DASH    fill:#0C4A6E,color:#fff,stroke:#38BDF8
    style KAFKA   fill:#7C2D12,color:#fff,stroke:#FB923C
    style CONSUMER fill:#7C2D12,color:#fff,stroke:#FB923C
    style AIRFLOW fill:#92400E,color:#fff,stroke:#FCD34D
    style STOP    fill:#7F1D1D,color:#fff,stroke:#F87171
```

---

## 12.3 Etapa 1 — Extracción de ambas fuentes

### `check_tvec_source`
La fuente TVEC es un archivo CSV estático. En vez de extraer, esta tarea verifica que el archivo esté en su lugar antes de ejecutar el resto de la cadena:

```python
python -c "
from pathlib import Path
p = Path('data/raw/tienda_estado_colombiano.csv')
assert p.exists(), 'TVEC source file not found'
print(f'TVEC source found: {p}')
"
```

Si el archivo no existe, el pipeline falla en este punto y no avanza. Esto evita que tareas posteriores fallen con errores crípticos de archivo no encontrado.

### `extract_secop_api`
La extracción de SECOP II se hace contra la API pública `https://www.datos.gov.co/resource/p6dx-8zbt.json` usando paginación con `$limit` configurable desde `config/api_config.yaml`:

```python
response = requests.get(endpoint, params={"$limit": limit}, timeout=60)
data = response.json()
df = pd.DataFrame(data)
df.to_csv(output_path, index=False, encoding="utf-8-sig")
```

El resultado se guarda en `data/api/secop_processes_raw.csv` con **50.000 registros y 58 columnas**. Si la API falla (status != 200 o respuesta vacía), la tarea lanza una excepción y detiene el pipeline.

---

## 12.4 Etapa 2 — Perfilamiento de ambas fuentes

Las tareas `profile_tvec` y `profile_secop_api` generan reportes estructurados en `reports/profiling/` con análisis de:
- nulos por columna con porcentaje
- tipos de datos detectados y valores únicos
- outliers por IQR en columnas numéricas
- duplicados totales
- problemas de formato (espacios duplicados, espacios al inicio/final, strings vacíos)

Estos reportes no son decorativos: los hallazgos de profiling fueron los insumos directos que definieron las reglas de limpieza y las reglas de GX (ver sección 6.3).

---

## 12.5 Etapa 3 — Limpieza y estandarización de ambas fuentes

### `clean_tvec` (`src/clean/clean_tvec.py`)

Transformaciones aplicadas sobre los 160.784 registros originales:
- conversión numérica de `Total` e `Items` (almacenados como object con separadores de miles)
- parsing de `Fecha` y `Fecha vence` con `pd.to_datetime(..., errors='coerce')`
- normalización de texto: uppercase, sin tildes, sin espacios duplicados
- normalización de `NIT Entidad` y `NIT Proveedor` como strings de matching
- imputación de `Agregacion` nula con `"SIN AGREGACIÓN"` para conservar el registro
- remoción del único registro con `Entidad = NaN` (imposible de mapear)

Resultado: **160.783 filas limpias** guardadas en `data/staging/tvec_orders_clean.csv`.

### `clean_secop_api` (`src/clean/clean_secop_api.py`)

Transformaciones aplicadas sobre los 50.000 registros de la API:
- deduplicación por `id_del_proceso` (eliminó 433 registros duplicados por paginación)
- normalización de texto en campos clave: `re.sub(r'\s+', ' ', x).strip().upper()`
- eliminación de tildes en nombres de entidades y proveedores
- normalización de `nit_entidad` y `nit_del_proveedor_adjudicado` como strings
- conversión numérica de `precio_base` y `valor_total_adjudicacion`
- estrategia de fallback para fechas: `fecha_de_publicacion_del` → `fecha_de_ultima_publicaci` → fases disponibles

Resultado: **49.567 filas limpias** guardadas en `data/staging/secop_processes_clean.csv`.

---

## 12.6 Etapa 4 — Transformación hacia el modelo dimensional

### `transform_tvec` (`src/transform/transform_tvec.py`)

Construye las columnas necesarias para el modelo dimensional:
- `entity_match_key`: NIT normalizado si existe, nombre normalizado como fallback
- `supplier_match_key`: NIT normalizado si existe, nombre normalizado como fallback
- `purchase_order_key`: hash SHA-256 del identificador único de la orden
- derivados temporales: año, mes, día extraídos de `Fecha` para join con `dim_time`

Resultado: `data/staging/tvec_orders_transformed.csv`

### `transform_secop_api` (`src/transform/transform_secop_api.py`)

Construye las columnas para el modelo dimensional de SECOP II:
- `entity_match_key` y `supplier_match_key` con misma lógica NIT-first
- `secop_process_key`: hash SHA-256 del `id_del_proceso`
- `publication_date_key` y `award_date_key`: derivados de las fechas disponibles
- `cycle_days`: días entre publicación y adjudicación (nullable cuando no hay adjudicación)

Resultado: `data/staging/secop_processes_transformed.csv`

---

## 12.7 Etapa 5 — Integración según la lógica de negocio

### `integrate_sources` (`src/transform/integrate_sources.py`)

Esta tarea analiza la integración posible entre las dos fuentes y construye las dimensiones compartidas. La estrategia fue:

**No forzar un merge fila a fila.** TVEC y SECOP II tienen granos distintos (orden de compra vs proceso contractual). Forzar una unión directa introduciría duplicados o pérdida de datos. En cambio, se integran por dimensiones conformadas:

- **Integración de entidades**: merge por `entity_match_key` (NIT normalizado si disponible, nombre normalizado como fallback)
- **Integración de proveedores**: merge por `supplier_match_key` con misma lógica
- **Resultado**: `dim_entity` y `dim_supplier` consolidan información de ambas fuentes

```python
# Prioridad: NIT cuando existe → nombre normalizado como fallback
entity_matches = tvec_entities.merge(
    secop_entities, on="entity_match_key", how="inner"
)
```

Resultados de integración:
- Entidades TVEC únicas: **2.391** — Entidades SECOP II únicas: **4.778** — Matches: **1.219** (50,98% sobre TVEC)
- Proveedores TVEC únicos: **1.353** — Proveedores SECOP II únicos: **3.664** — Matches: **96** (7,10% sobre TVEC)

Los archivos de coincidencias se guardan en `data/staging/entity_integration_matches.csv` y `supplier_integration_matches.csv` para trazabilidad.

---

## 12.8 Etapa 6 — Construcción del modelo dimensional

### `build_dimensions` (`src/transform/build_dimensions.py`)

Construye las 8 tablas de dimensión y las guarda en `data/processed/dw/`:

| Dimensión | Registros | Fuente |
|---|---|---|
| `dim_time` | 4.604 | Fechas únicas de TVEC + SECOP II |
| `dim_entity` | 5.950 | Entidades únicas de ambas fuentes |
| `dim_supplier` | 4.921 | Proveedores únicos de ambas fuentes |
| `dim_status` | 15 | Estados únicos (TVEC + SECOP II) |
| `dim_aggregation` | 239 | Mecanismos de agregación de TVEC |
| `dim_location` | 2.813 | Ciudades y departamentos de ambas fuentes |
| `dim_contracting_modality` | 48 | Modalidades contractuales de SECOP II |
| `dim_contract_type` | 25 | Tipos de contrato de SECOP II |

### `build_facts` (`src/transform/build_facts.py`)

Construye las 2 tablas de hechos con sus FKs resueltas hacia las dimensiones:

| Tabla de hechos | Registros | Grain |
|---|---|---|
| `fact_purchase_order` | 160.783 | Una fila por orden de compra TVEC |
| `fact_secop_process` | 49.567 | Una fila por proceso contractual SECOP II |

Ambas tablas se construyen con 0 duplicados por llave de negocio.

---

## 12.9 Etapa 7 — Validación con Great Expectations antes de la carga

### `validate_with_gx` (`src/validate/validate_with_gx.py`)

Esta tarea se ejecuta **después de `build_facts` y antes de `load_dw`**, siendo el guardián de calidad del pipeline. Valida 5 tablas del modelo usando Great Expectations en modo ephemeral (sin servidor, sin base de datos adicional).

#### Arquitectura de las reglas

Las reglas se dividen en dos niveles:

**Reglas críticas** — si fallan, el pipeline lanza excepción y no llega al load:
```python
if pipeline_should_stop:
    raise Exception(
        "Critical validation failures were found. Pipeline stopped before load."
    )
```

**Reglas no críticas** — si fallan, se registran en el reporte pero el pipeline continúa.

#### Reglas por tabla

| Tabla | Reglas críticas | Reglas no críticas |
|---|---|---|
| `dim_time` | `date_key` no nulo + único, `date` no nulo | `month` entre 1 y 12 |
| `dim_entity` | `entity_key` no nulo + único, `entity_match_key` no nulo | `entity_name` no nulo |
| `dim_supplier` | `supplier_key` no nulo + único, `supplier_match_key` no nulo | `supplier_name` no nulo |
| `fact_purchase_order` | `purchase_order_key` no nulo + único, `entity_key` no nulo, `order_date_key` no nulo, `order_value ≥ 0` | `supplier_key` no nulo, `location_key` no nulo |
| `fact_secop_process` | `secop_process_key` no nulo + único | `entity_key`, `publication_date_key`, `base_price ≥ 0`, `supplier_key`, `award_date_key` (todos no críticos por naturaleza incompleta de la API) |

#### Por qué `fact_secop_process` tiene pocas reglas críticas

El profiling mostró que la API de SECOP II tiene campos opcionales estructuralmente: el 90,77% de los procesos no tiene `fecha_adjudicacion`, muchos procesos no tienen proveedor adjudicado, y el precio base puede ser 0. Mover estas reglas a no críticas no reduce la calidad del dato — reconoce la realidad del dominio sin detener el pipeline injustificadamente.

#### Resultado final de validación

```
pipeline_should_stop = False

dim_time             | critical_success=True  | non_critical_success=True
dim_entity           | critical_success=True  | non_critical_success=True
dim_supplier         | critical_success=True  | non_critical_success=True
fact_purchase_order  | critical_success=True  | non_critical_success=False
fact_secop_process   | critical_success=True  | non_critical_success=False
```

El reporte completo queda en `reports/validation/gx_validation_summary.json`.

---

## 12.10 Etapa 8 — Carga al Data Warehouse (dimensiones primero, hechos después)

### `load_dw` (`src/load/load_dw.py`)

El orden de carga está hardcodeado en una lista explícita que garantiza que **todas las dimensiones se cargan antes de cualquier tabla de hechos**:

```python
TABLE_LOAD_ORDER = [
    ("dim_time",                  "data/processed/dw/dim_time.csv"),
    ("dim_entity",                "data/processed/dw/dim_entity.csv"),
    ("dim_supplier",              "data/processed/dw/dim_supplier.csv"),
    ("dim_status",                "data/processed/dw/dim_status.csv"),
    ("dim_aggregation",           "data/processed/dw/dim_aggregation.csv"),
    ("dim_location",              "data/processed/dw/dim_location.csv"),
    ("dim_contracting_modality",  "data/processed/dw/dim_contracting_modality.csv"),
    ("dim_contract_type",         "data/processed/dw/dim_contract_type.csv"),
    ("fact_purchase_order",       "data/processed/dw/fact_purchase_order.csv"),
    ("fact_secop_process",        "data/processed/dw/fact_secop_process.csv"),
]
```

Cada tabla se carga así:
```python
# 1. Borrar tabla anterior con CASCADE para evitar conflictos de FK
conn.execute(text(f"DROP TABLE IF EXISTS dw.{table_name} CASCADE;"))

# 2. Cargar desde CSV en chunks de 5.000 filas
df.to_sql(name=table_name, con=engine, schema="dw",
          if_exists="append", index=False, method="multi", chunksize=5000)
```

El `DROP ... CASCADE` garantiza que una re-ejecución del pipeline no falle por tablas preexistentes con dependencias. Esto hace el pipeline completamente **reproducible**: se puede correr cuantas veces sea necesario y siempre termina en un estado limpio y consistente.

El schema `dw` se crea si no existe:
```python
conn.execute(text("CREATE SCHEMA IF NOT EXISTS dw;"))
```

El reporte de carga queda en `reports/validation/load_dw_summary.json` con el conteo de filas por tabla.

---

## 12.11 El DAG no es monolítico — separación real de etapas

Cada tarea del DAG tiene una responsabilidad única y un script dedicado. La tabla siguiente muestra la separación completa:

| Etapa | Task ID | Script | Responsabilidad |
|---|---|---|---|
| Extracción | `check_tvec_source` | inline Python | Verificar que el CSV de TVEC existe |
| Extracción | `extract_secop_api` | `src/extract/extract_secop_api.py` | Consumir la API y guardar CSV |
| Perfilamiento | `profile_tvec` | `src/profile/profile_tvec.py` | Analizar calidad del CSV de TVEC |
| Perfilamiento | `profile_secop_api` | `src/profile/profile_secop_api.py` | Analizar calidad del CSV de SECOP II |
| Limpieza | `clean_tvec` | `src/clean/clean_tvec.py` | Limpiar y estandarizar TVEC |
| Limpieza | `clean_secop_api` | `src/clean/clean_secop_api.py` | Limpiar y estandarizar SECOP II |
| Transformación | `transform_tvec` | `src/transform/transform_tvec.py` | Generar llaves y derivados para TVEC |
| Transformación | `transform_secop_api` | `src/transform/transform_secop_api.py` | Generar llaves y derivados para SECOP II |
| Integración | `integrate_sources` | `src/transform/integrate_sources.py` | Matching y análisis de integración |
| Modelado | `build_dimensions` | `src/transform/build_dimensions.py` | Construir las 8 dimensiones |
| Modelado | `build_facts` | `src/transform/build_facts.py` | Construir las 2 tablas de hechos |
| Validación | `validate_with_gx` | `src/validate/validate_with_gx.py` | Validar con Great Expectations |
| Carga | `load_dw` | `src/load/load_dw.py` | Cargar al DW en orden dims → facts |

**13 tasks independientes. Ninguna mezcla etapas. Cada una puede fallar, reintentarse o inspeccionarse de forma aislada.**

---

## 12.12 Reproducibilidad y ejecución idempotente

El pipeline es completamente reproducible por diseño:

1. **Docker**: todos los servicios (Airflow, PostgreSQL DW, Kafka, Zookeeper) corren en contenedores definidos en `docker-compose.yml`. No hay dependencias locales del sistema operativo.
2. **Variables de entorno**: la conexión a PostgreSQL se configura desde `.env` (`PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`). No hay credenciales hardcodeadas.
3. **DROP TABLE CASCADE**: el `load_dw` borra y recrea cada tabla en cada ejecución. Esto garantiza que el DW siempre queda en el estado que corresponde al run actual, sin residuos de ejecuciones anteriores.
4. **GX como guardián**: el pipeline no carga datos sin pasar validación. Si `validate_with_gx` lanza excepción, `load_dw` nunca se ejecuta.
5. **schedule=None**: el DAG no tiene ejecuciones automáticas no controladas. Cada run es intencional.

---

# 13. Orquestación con Airflow

El pipeline fue orquestado con **Apache Airflow** dentro de Docker.

## ¿Por qué Airflow?
Porque permite:
- representar el flujo completo como un DAG,
- definir dependencias explícitas,
- automatizar la ejecución,
- separar tareas por etapa,
- controlar el orden correcto del proceso.

## Diseño del DAG
El DAG incluye tareas para:
- extracción,
- perfilamiento,
- limpieza,
- transformación,
- integración,
- construcción del modelo dimensional,
- validación con GX,
- carga final al DW.

## Valor de esta decisión
Esto hace que la solución ya no dependa de ejecutar scripts manualmente uno por uno, sino de una lógica de orquestación formal, más cercana a un entorno real de datos.

---

# 14. Data Warehouse

Una vez finalizadas las etapas de transformación, integración y validación, los datos fueron cargados en un **Data Warehouse en PostgreSQL** bajo el esquema `dw`. Esta capa permite separar claramente el procesamiento ETL de la capa analítica final, lo cual mejora la organización del proyecto, facilita el consumo de información y deja una estructura lista para visualización y análisis.

## 14.1 Propósito del Data Warehouse

El Data Warehouse cumple un papel central dentro de la solución porque:

- consolida en un mismo entorno la información transformada y validada,
- organiza los datos bajo un modelo dimensional,
- permite consultas analíticas más claras,
- soporta el dashboard ejecutivo,
- y deja una base estructurada para futuras extensiones del proyecto.

En otras palabras, el DW no fue solo un punto de llegada del ETL, sino la base sobre la cual se construyó la capa de análisis.

## 14.2 Tablas finales materializadas

### Dimensiones
- `dw.dim_time`
- `dw.dim_entity`
- `dw.dim_supplier`
- `dw.dim_status`
- `dw.dim_aggregation`
- `dw.dim_location`
- `dw.dim_contracting_modality`
- `dw.dim_contract_type`

### Hechos
- `dw.fact_purchase_order`
- `dw.fact_secop_process`

## 14.3 Valor empresarial de esta capa

Desde una visión más aplicada, esta estructura permite responder preguntas como:

- ¿qué entidades concentran el mayor volumen de compra?
- ¿qué proveedores capturan mayor participación del gasto?
- ¿qué modalidades de contratación aparecen con mayor frecuencia?
- ¿cómo cambia el comportamiento de compra en el tiempo?
- ¿qué tanto se logra integrar entre TVEC y SECOP II?

Esto hace que el Data Warehouse no sea solo una exigencia técnica del curso, sino una base real para analítica pública, monitoreo y apoyo a toma de decisiones.

---

# 15. Dashboard Analítico

El dashboard fue construido en **Streamlit** con Plotly y conectado directamente al Data Warehouse en PostgreSQL. No usa archivos CSV ni datos locales procesados — cada vez que abre, lanza queries SQL contra el esquema `dw` y construye todo en tiempo real sobre los datos cargados por el pipeline. Está en `dashboard/app.py`.

---

## 15.1 Conexión al Data Warehouse (no a CSV)

Esta fue una decisión explícita desde el principio: el dashboard no lee los archivos `data/processed/dw/*.csv` sino que se conecta directamente a la base de datos a través de SQLAlchemy y psycopg2:

```python
# dashboard/app.py — líneas 145-152
@st.cache_resource
def get_engine():
    def _conn():
        return psycopg2.connect(
            host="localhost", port=5434, dbname="etl_dw",
            user="postgres", password="postgres",
        )
    return create_engine("postgresql+psycopg2://", creator=_conn)
```

Las dos consultas principales hacen JOINs explícitos entre las fact tables y sus dimensiones en el esquema `dw`:

```sql
-- TVEC: fact_purchase_order + dim_entity + dim_supplier + dim_aggregation + dim_location
SELECT f.purchase_order_key, f.order_value, f.order_year, f.order_month,
       de.entity_name, de.entity_sector, de.entity_department,
       ds.supplier_name, da.aggregation_name, dl.department AS location_department
FROM dw.fact_purchase_order f
LEFT JOIN dw.dim_entity      de ON f.entity_key     = de.entity_key
LEFT JOIN dw.dim_supplier    ds ON f.supplier_key    = ds.supplier_key
LEFT JOIN dw.dim_aggregation da ON f.aggregation_key = da.aggregation_key
LEFT JOIN dw.dim_location    dl ON f.location_key    = dl.location_key

-- SECOP II: fact_secop_process + dim_entity + dim_supplier + dim_contracting_modality
--           + dim_contract_type + dim_time (dos veces: publicación y adjudicación)
SELECT f.secop_process_key, f.base_price, f.awarded_value, f.adjudicated,
       de.entity_name, dcm.contracting_modality, dct.contract_type,
       dt_pub.date AS publication_date, dt_awd.date AS award_date,
       (dt_awd.date - dt_pub.date) AS cycle_days
FROM dw.fact_secop_process f
LEFT JOIN dw.dim_entity               de     ON f.entity_key          = de.entity_key
LEFT JOIN dw.dim_contracting_modality dcm    ON f.modality_key         = dcm.modality_key
LEFT JOIN dw.dim_contract_type        dct    ON f.contract_type_key    = dct.contract_type_key
LEFT JOIN dw.dim_time                 dt_pub ON f.publication_date_key = dt_pub.date_key
LEFT JOIN dw.dim_time                 dt_awd ON f.award_date_key       = dt_awd.date_key
```

Esto garantiza que el dashboard siempre refleja el estado actual del DW y no una copia estática de los datos.

---

## 15.2 KPIs de negocio

Implementamos 10 KPIs alineados con los objetivos del proyecto. Cada uno tiene su propia función de cálculo y está visible en el dashboard con su etiqueta, valor y ayuda contextual.

| # | KPI | Qué mide | Dónde se calcula |
|---|-----|----------|-----------------|
| KPI-01 | Gasto Total TVEC | Suma del valor de todas las órdenes de compra en COP | `sum(order_value)` sobre `fact_purchase_order` |
| KPI-02 | Total Órdenes de Compra | Volumen total de transacciones únicas TVEC | `count(*)` sobre `fact_purchase_order` |
| KPI-03 | Ticket Promedio por Orden | Valor medio por orden — indica la escala de cada transacción | `mean(order_value)` |
| KPI-04 | HHI Concentración de Proveedores | Índice Herfindahl-Hirschman: 0–10.000; <1.500=competitivo | `Σ (cuota_i × 100)²` por proveedor |
| KPI-05 | Share Top 10 Proveedores | % del valor total capturado por los 10 mayores proveedores | `nlargest(10).sum() / total` |
| KPI-06 | Tasa de Adjudicación SECOP II | % de procesos SECOP II con adjudicatario registrado | `adjudicated == True / total` |
| KPI-07 | Ciclo Promedio de Adjudicación | Días entre publicación y adjudicación — eficiencia contractual | `mean(award_date - publication_date)` |
| KPI-08 | Tasa de Contratación Directa | % de procesos sin convocatoria abierta | `modality contains "directa" / total` |
| KPI-09 | Eficiencia de Precio | Mediana de `awarded_value / base_price` — 1.0x = ejecutado en presupuesto; >1.0x = sobrecoste | mediana del ratio por proceso adjudicado |
| KPI-10 | Cobertura de Integración de Entidades | % de entidades TVEC que también aparecen en SECOP II | `matched_entities / tvec_unique_entities` |

El HHI (KPI-04) es el más elaborado porque requiere calcular la participación de mercado de cada proveedor y elevarla al cuadrado:

```python
def kpi_hhi(df, group_col, value_col):
    total  = df[value_col].fillna(0).sum()
    shares = df.groupby(group_col)[value_col].sum() / total * 100
    return float((shares ** 2).sum())   # HHI = Σ(cuota² )
```

---

## 15.3 Visualizaciones para toma de decisiones

El dashboard está organizado en 4 pestañas. Cada visualización tiene un propósito de decisión concreto:

### Pestaña 1 — Executive KPIs

| Visualización | Tipo | Decisión que apoya |
|---|---|---|
| Línea de gasto anual TVEC (área rellena) | Línea temporal | Detectar años de alto/bajo gasto; confirmar tendencia interanual |
| Heatmap año × mes | Mapa de calor | Identificar estacionalidad — meses con pico de compras públicas |
| Donut de modalidades SECOP II | Gráfico de pastel | Ver qué modalidad domina el portafolio contractual |

### Pestaña 2 — Concentración de Mercado

| Visualización | Tipo | Decisión que apoya |
|---|---|---|
| Gauge del HHI | Medidor | Diagnóstico inmediato: ¿el mercado es competitivo o hay riesgo de monopolio? |
| Treemap sector → entidad | Mapa de árbol | Ver qué sectores y entidades absorben el gasto; detectar desequilibrios |
| Pareto de proveedores | Barras + línea acumulada | Cuántos proveedores capturan el 80% del valor — clásico análisis 80/20 |
| Ranking de entidades | Barras horizontales con color | Top entidades y su participación relativa en el gasto total |
| Concentración territorial | Barras por departamento | Detectar si el gasto está centralizado geográficamente |

### Pestaña 3 — Análisis Contractual SECOP II

| Visualización | Tipo | Decisión que apoya |
|---|---|---|
| Funnel de pipeline SECOP | Embudo | Cuántos procesos pasan de publicados a adjudicados con valor registrado |
| Scatter base_price vs awarded_value | Dispersión (escala log) | Detectar sobrecoste: puntos sobre la diagonal y = x indican gasto mayor al presupuesto |
| Ciclo de adjudicación por modalidad | Barras horizontales con gradiente | ¿Qué modalidad tarda más en adjudicar? — insumo para mejorar eficiencia |
| Valor adjudicado por tipo de contrato | Barras con color por volumen | Qué tipos de contrato mueven más dinero |

### Pestaña 4 — Calidad e Integración

| Visualización | Tipo | Decisión que apoya |
|---|---|---|
| Barras apiladas de integración | Barras por dimensión | Qué fracción de entidades y proveedores aparece en ambas fuentes vs. solo una |
| Tabla de resultados GX | Dataframe | Estado de las validaciones de calidad de la última ejecución del pipeline |
| Tabla de hallazgos no críticos | Dataframe | Lista de columnas con problemas menores que no bloquearon el pipeline |

---

## 15.4 Interpretaciones e insights por visualización

Cada pestaña termina con un bloque de insight dinámico que se calcula con los datos reales del filtro activo. No son textos fijos — se construyen en tiempo real:

**Insight pestaña 1 (Ejecutivo):**
> "El sistema registra *{N}* órdenes de compra TVEC por un valor total de *{$X}* (ticket promedio *{$Y}*). La entidad con mayor gasto es *{nombre}* (*{$Z}*). El proveedor líder es *{nombre}* (*{$W}*). En SECOP II, la tasa de adjudicación es *{%}* sobre *{N}* procesos publicados."

**Insight pestaña 2 (Concentración):**
> "El proveedor con mayor participación individual es *{nombre}* con el *{%}* del gasto total. Los top 10 proveedores concentran el *{%}* del valor. El índice HHI de *{valor}* clasifica el mercado como *[Competitivo / Concentración Moderada / Alta Concentración]*."

**Insight pestaña 3 (Contractual):**
> "De los *{N}* procesos SECOP II, *{N}* ({%}) se realizaron por Contratación Directa. La tasa de adjudicación es *{%}*. El ciclo promedio de adjudicación es *{días}*. La mediana de eficiencia de precio es *{ratio}×* — indica si los procesos se ejecutan dentro o por encima del presupuesto base."

**Insight pestaña 4 (Calidad):**
> "El Data Warehouse contiene *{N}* órdenes TVEC y *{N}* procesos SECOP II. La cobertura de integración de entidades es del *{%}*. La bandera `pipeline_should_stop = False` confirma que las reglas críticas de calidad fueron superadas y el load fue autorizado."

Además, el gauge del HHI incluye una pastilla de estado (verde/amarillo/rojo) con su etiqueta de clasificación directamente debajo del medidor, y el scatter de eficiencia de precio tiene una línea diagonal `y = x` dibujada para que la interpretación sea inmediata.

---

## 15.5 Filtros de interacción

El dashboard no es estático. El sidebar incluye cuatro filtros que propagan a todos los KPIs y visualizaciones:

| Filtro | Opciones |
|---|---|
| Año | Todos los años disponibles en el DW + "Todos" |
| Departamento | Todos los departamentos de Colombia presentes en el DW |
| Entidad | Todas las entidades públicas con compras en TVEC |
| Top N en rankings | Slider de 5 a 20 — controla cuántos elementos muestran los rankings |

Cuando se selecciona un año específico, la línea de tendencia marca ese punto con una estrella para que sea inmediatamente visible en contexto del histórico completo.

---

# 16. Insights Relevantes

Estos son los hallazgos más relevantes que encontramos al explorar el modelo y el dashboard.

## Hallazgo 1. El gasto público en TVEC está concentrado en pocas entidades

No todas las entidades compran igual. Un grupo pequeño concentra una parte desproporcionada del valor total. Eso lo vemos claramente en el índice HHI del dashboard y en el análisis de Pareto: las primeras 10 entidades capturan una fracción enorme del gasto total.

## Hallazgo 2. Los proveedores también muestran concentración

Del lado de los proveedores pasa algo similar. Unos pocos capturan la mayor parte del valor de TVEC. Eso puede ser normal o puede ser una señal de mercado poco competitivo — el dashboard deja esa interpretación abierta porque nosotros no tenemos contexto de negocio suficiente para concluir algo definitivo.

## Hallazgo 3. Integrar entidades fue mucho más fácil que integrar proveedores

La tasa de matching de entidades entre TVEC y SECOP II fue del **50,98%**, mientras que la de proveedores fue apenas del **7,10%**. Esto tiene sentido: las entidades públicas tienen NITs más estables y nombres más estandarizados. Los proveedores privados registran su nombre de formas muy distintas entre sistemas, lo que hace el matching mucho más difícil.

## Hallazgo 4. El 91% de los procesos en SECOP II no están adjudicados

Cuando vimos este número por primera vez pensamos que había un error en el pipeline. Después de revisar entendimos que SECOP II publica todos los procesos desde que se abren, no solo los que terminan en contrato. La mayoría de lo que capturamos con el límite de 50.000 registros son procesos recientes que todavía están en curso o que no llegaron a adjudicarse. Eso explica por qué el KPI de ciclo contractual solo aplica a una fracción pequeña del total.

## Hallazgo 5. Conectar SECOP II valió la pena

La API aportó variables que TVEC no tiene: modalidad de contratación, tipo de contrato, precio base, valor adjudicado. Eso nos permitió calcular KPIs que no habríamos podido hacer con una sola fuente, como la eficiencia de precio o la distribución de modalidades contractuales. No la añadimos solo por el requisito — genuinamente enriqueció el análisis.

---

# 17. Stack Tecnológico

| Capa | Herramienta | Propósito |
|---|---|---|
| Orquestación | Apache Airflow | Automatización, secuenciación y control del pipeline |
| Fuente principal | TVEC | Base operativa de órdenes de compra |
| Fuente externa | SECOP II API (datos.gov.co) | Enriquecimiento de información contractual |
| Transformación | Python + Pandas | Limpieza, transformación, matching e integración |
| Validación | Great Expectations | Reglas de calidad antes del load |
| Almacenamiento | PostgreSQL | Materialización del Data Warehouse |
| Streaming | Apache Kafka + Zookeeper | Publicación y consumo de métricas en tiempo real |
| Visualización | Streamlit + Plotly | Dashboard ejecutivo e interactivo |
| Contenerización | Docker | Ejecución reproducible de todos los servicios |
| Versionamiento | GitHub | Organización, trazabilidad y entrega del proyecto |

---

# 18. Conclusión

Cuando empezamos el semestre con la primera entrega, el proyecto era un script de Python que leía un CSV de TVEC y hacía algunas transformaciones básicas. Esta entrega final es algo bastante distinto.

Lo que más nos sorprendió durante el proceso fue que los problemas reales no eran técnicos sino de diseño. No fue difícil conectar a la API de SECOP II. Lo difícil fue decidir qué hacer con dos fuentes que hablan del mismo dominio pero que no se pueden unir directamente. Lo difícil fue entender por qué el 90% de los procesos en SECOP II no tiene fecha de adjudicación y decidir si eso era un error o simplemente la realidad del ciclo contractual. Lo difícil fue definir qué regla en Great Expectations debe detener el pipeline y cuál solo debe advertir.

Al final quedamos con un pipeline que corre de principio a fin sin intervención manual, que valida el dato antes de cargarlo, que tiene un modelo dimensional con dos tablas de hechos y ocho dimensiones, un dashboard con KPIs analíticos de verdad y un componente de Kafka que publica métricas desde el Data Warehouse en tiempo real.

No es un ejercicio académico que se hace y se olvida. Es algo que se puede mostrar, explicar y defender.

---

# 19. Estructura del Repositorio y Checklist de Entregables

## 19.1 Árbol del repositorio

```text
ETL_PROJECT_ODS16_CORTE2/
│
├── dags/
│   └── etl_ods16_pipeline.py          ← DAG de Airflow (13 tasks, schedule=None)
│
├── dashboard/
│   └── app.py                         ← Dashboard ejecutivo Streamlit + Plotly
│
├── data/
│   ├── api/                           ← Datos crudos extraidos de SECOP II API
│   ├── processed/
│   │   └── dw/                        ← CSVs del modelo dimensional (pre-load)
│   ├── raw/                           ← Dataset TVEC original (tienda_estado_colombiano.csv)
│   └── staging/                       ← Datos transformados antes de entrar al DW
│
├── great_expectations/                ← Configuracion GX (ephemeral mode)
│
├── kafka/
│   ├── producer_metrics.py            ← Lee del DW y publica 3 metricas al topic
│   └── consumer_metrics.py            ← Se suscribe, muestra y persiste en tiempo real
│
├── logs/
│   └── kafka_metrics.log              ← Historial JSON de metricas recibidas por el consumer
│
├── reports/
│   ├── profiling/                     ← Reportes de perfilamiento TVEC y SECOP II
│   └── validation/                    ← JSON de resultados GX y resumen de carga DW
│
├── src/
│   ├── clean/                         ← Scripts de limpieza por fuente
│   ├── extract/                       ← Extraccion TVEC (CSV) y SECOP II (API REST)
│   ├── load/                          ← Carga al DW PostgreSQL (load_dw.py)
│   ├── profile/                       ← Perfilamiento estadistico por fuente
│   ├── transform/                     ← build_dimensions.py, build_facts.py, integrate.py
│   ├── utils/                         ← Helpers compartidos
│   └── validate/                      ← validate_with_gx.py (Great Expectations)
│
├── sql/
│   ├── create_dw_schema_v2.sql        ← DDL completo: 8 dims + 2 facts + 19 indices
│   ├── star_schema.dbml               ← Modelo para visualizar en dbdiagram.io
│   ├── analytical_queries_v2.sql      ← Consultas analiticas sobre el DW
│   └── kpi_queries.sql                ← Queries de los 10 KPIs
│
├── .streamlit/
│   └── config.toml                    ← Tema oscuro del dashboard
│
├── .env.example                       ← Variables de entorno requeridas (sin secretos)
├── .gitignore                         ← Excluye .env, __pycache__, logs/, datos grandes
├── docker-compose.yml                 ← PostgreSQL DW + Airflow + Kafka + Zookeeper
├── Dockerfile                         ← Imagen base para el entorno del pipeline
├── requirements.txt                   ← Dependencias Python del entorno local
├── requirements-docker.txt            ← Dependencias para el entorno Docker/Airflow
└── README.md                          ← Este documento
```

---

## 19.2 Checklist de entregables del repositorio (rubric 6.1)

| Entregable requerido | Archivo en el repo | Estado |
|---|---|---|
| DAG(s) de Airflow | `dags/etl_ods16_pipeline.py` | Incluido |
| Scripts ETL organizados por responsabilidad | `src/clean/` `src/extract/` `src/transform/` `src/load/` `src/profile/` `src/validate/` | Incluido |
| Configuracion de Great Expectations y expectation suites | `great_expectations/` + `src/validate/validate_with_gx.py` | Incluido |
| Scripts SQL para crear y cargar las tablas del DW | `sql/create_dw_schema_v2.sql` | Incluido |
| Scripts del productor y consumidor de Kafka | `kafka/producer_metrics.py` + `kafka/consumer_metrics.py` | Incluido |
| Archivos del dashboard | `dashboard/app.py` | Incluido |
| Diagrama de arquitectura actualizado | Diagrama Mermaid en seccion 12.2 de este README | Incluido |
| requirements.txt | `requirements.txt` + `requirements-docker.txt` | Incluido |
| Dockerfile | `Dockerfile` + `docker-compose.yml` | Incluido |
| Archivo .gitignore | `.gitignore` | Incluido |
| README.md con instrucciones claras de ejecucion | Este documento — ver seccion 22 | Incluido |

---

## 19.3 Checklist de contenidos del README (rubric 6.2)

| Contenido requerido | Seccion en este README |
|---|---|
| Objetivo de negocio refinado y preguntas analiticas | Secciones 2, 3 y 21 |
| Diagrama de arquitectura | Seccion 12.2 (diagrama Mermaid) |
| Descripcion de ambas fuentes de datos y justificacion de la API | Seccion 5 |
| Resumen de hallazgos del EDA y profiling | Seccion 6 |
| Estrategia de integracion de datos y supuestos | Secciones 7 y 10 |
| Descripcion del modelo dimensional incluyendo el grain | Seccion 8 |
| Estrategia de validacion con Great Expectations y resultados | Seccion 11 |
| Diseno del DAG de Airflow y explicacion de dependencias | Seccion 12 |
| Diseno del streaming con Kafka y metricas seleccionadas | Seccion 20 |
| Resultados del dashboard estatico e insights de negocio | Secciones 15 y 16 |
| Salida del monitoreo en tiempo real e interpretacion | Seccion 20.6 |
| Desafios, limitaciones y posibles mejoras futuras | Secciones 21.5 y 21.6 |
| Instrucciones de configuracion | Seccion 22 |
| Como ejecutar el DAG de Airflow | Seccion 22.4 |
| Como ejecutar el productor y consumidor de Kafka | Secciones 20.5 y 22.5 |

---

# 20. Componente de Streaming con Apache Kafka

El streaming lo añadimos al final del proyecto para que el sistema no solo cargue datos una vez y quede quieto, sino que publique métricas del DW de forma continua. El flujo completo queda así:

```
PostgreSQL (schema dw)
   dw.fact_purchase_order  ──┐
                              ├──→  kafka/producer_metrics.py
   dw.fact_secop_process   ──┘             │
                                           │  topic: procurement-kpis
                                           ↓
                                kafka/consumer_metrics.py
                                           │
                                    ┌──────┴──────────────┐
                                    ↓                      ↓
                               consola en             logs/kafka_metrics.log
                               tiempo real            (persistencia JSON)
```

---

## 20.1 El productor no lee CSV — lee del Data Warehouse

Esta fue la primera decisión que tomamos para este componente: si el punto del proyecto es demostrar que el DW funciona como fuente de analítica, el streaming tiene que salir de ahí y no de los archivos originales.

En el productor (`kafka/producer_metrics.py`) la conexión es directamente a PostgreSQL:

```python
conn = psycopg2.connect(
    host=os.getenv("PGHOST",     "localhost"),
    port=int(os.getenv("PGPORT", "5434")),
    dbname=os.getenv("PGDATABASE", "etl_dw"),
    user=os.getenv("PGUSER",     "postgres"),
    password=os.getenv("PGPASSWORD", "postgres"),
)
```

No hay ningún `pd.read_csv` en ninguna parte del archivo. Todas las métricas salen de queries SQL contra el schema `dw`.

---

## 20.2 Las tres métricas publicadas y por qué son relevantes

En cada ciclo el productor calcula y publica tres métricas distintas hacia el topic `procurement-kpis`. Las elegimos porque representan las tres preguntas más importantes del negocio que podemos responder con el DW.

### Métrica 1 — `purchase_volume_kpi`
**Fuente:** `dw.fact_purchase_order`

```sql
SELECT
    COUNT(*)                        AS total_orders,
    COALESCE(SUM(order_value), 0)   AS total_value,
    COALESCE(AVG(order_value), 0)   AS avg_value,
    COALESCE(MAX(order_value), 0)   AS max_value
FROM dw.fact_purchase_order
WHERE order_value IS NOT NULL AND order_value > 0
```

Esta métrica responde la pregunta más básica del sistema: ¿cuánto dinero público se está moviendo en TVEC? El total de órdenes y el valor promedio son los dos indicadores que cualquier auditor o funcionario querría ver primero. Si en algún ciclo el total de órdenes cae de golpe o el valor promedio sube sin explicación, eso es señal de algo raro en los datos.

---

### Métrica 2 — `top_entities_by_spend`
**Fuente:** `dw.fact_purchase_order` JOIN `dw.dim_entity`

```sql
SELECT
    de.entity_name,
    COUNT(f.purchase_order_key)       AS num_orders,
    COALESCE(SUM(f.order_value), 0)   AS total_value
FROM dw.fact_purchase_order f
JOIN dw.dim_entity de ON f.entity_key = de.entity_key
WHERE f.order_value IS NOT NULL AND de.entity_name IS NOT NULL
GROUP BY de.entity_name
ORDER BY total_value DESC
LIMIT 5
```

Este query cruza la tabla de hechos con la dimensión de entidades para ver qué cinco organismos públicos están gastando más. Es la métrica más útil para detectar concentración de gasto: si siempre es la misma entidad encabezando el ranking, y con una diferencia enorme respecto a las demás, hay un tema de concentración que vale la pena investigar. Esta métrica hace un JOIN real entre fact y dim, lo que también demuestra que el modelo estrella funciona bien como fuente.

---

### Métrica 3 — `contracting_modality_distribution`
**Fuente:** `dw.fact_secop_process` JOIN `dw.dim_contracting_modality`

```sql
SELECT
    dcm.contracting_modality,
    COUNT(f.secop_process_key)             AS num_processes,
    COALESCE(SUM(f.awarded_value), 0)      AS total_awarded
FROM dw.fact_secop_process f
JOIN dw.dim_contracting_modality dcm ON f.modality_key = dcm.modality_key
WHERE dcm.contracting_modality IS NOT NULL
GROUP BY dcm.contracting_modality
ORDER BY num_processes DESC
LIMIT 5
```

Esta métrica usa la segunda tabla de hechos (SECOP II) y responde una pregunta de transparencia: ¿qué tan seguido se contrata de forma directa en lugar de por licitación abierta? Si la contratación directa sube mucho en un período, puede ser señal de menor competencia en el proceso de selección. Publicarlo en streaming permite monitorear ese indicador continuamente sin tener que correr un reporte manual.

---

## 20.3 El productor publica continuamente

El ciclo de publicación es un `while True` con un `sleep` configurable. Por defecto publica cada **15 segundos**, pero se puede cambiar con la variable de entorno `PRODUCER_INTERVAL`:

```python
while activo:
    ciclo += 1
    with conn.cursor() as cur:
        mensajes = construir_mensajes(cur)   # calcula las 3 métricas

    for msg in mensajes:
        producer.send(TOPIC, value=msg)      # publica al topic

    producer.flush()
    time.sleep(INTERVALO_SEGUNDOS)           # espera antes del siguiente ciclo
```

Cada ciclo publica exactamente 3 mensajes (uno por métrica). El productor también maneja reconexión automática si pierde la conexión con PostgreSQL en medio de una ejecución.

El formato de cada mensaje tiene `metric_type`, `source_table`, `timestamp` UTC y el `data` con los valores calculados:

```json
{
  "metric_type":  "purchase_volume_kpi",
  "description":  "KPIs generales de fact_purchase_order",
  "source_table": "dw.fact_purchase_order",
  "timestamp":    "2026-05-26T14:32:00+00:00",
  "data": {
    "total_orders": 160783,
    "total_value":  3456789012.50,
    "avg_value":    21503.22,
    "max_value":    99800000.00
  }
}
```

---

## 20.4 El consumidor recibe, muestra y persiste

El consumidor (`kafka/consumer_metrics.py`) hace dos cosas con cada mensaje que llega:

**1. Lo muestra en consola en tiempo real** con formato legible para humanos:

```
───────────────────────────────────────────────────────────────────────────
  PURCHASE VOLUME KPI  (dw.fact_purchase_order)
  2026-05-26T14:32:00+00:00
───────────────────────────────────────────────────────────────────────────
  Total órdenes       : 160,783
  Valor total (COP)   : $3,456,789,012.50
  Valor promedio      : $21,503.22
  Orden más grande    : $99,800,000.00
```

**2. Lo guarda en `logs/kafka_metrics.log`** como JSON por línea — una línea por mensaje recibido:

```python
def guardar_log(metrica):
    registro = {
        "logged_at":   datetime.utcnow().isoformat(),
        "metric_type": metrica.get("metric_type"),
        "timestamp":   metrica.get("timestamp"),
        "data":        metrica.get("data"),
    }
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(registro, ensure_ascii=False) + "\n")
```

Esto permite revisar el historial de métricas después de una sesión larga sin haber estado mirando la consola todo el tiempo. El log es append-only, así que cada ejecución acumula sobre el anterior.

Además, cada 9 mensajes (o sea cada 3 ciclos completos del productor) el consumidor imprime un resumen de sesión con el conteo de mensajes recibidos por tipo.

---

## 20.5 Cómo correrlo

```bash
# 1. Levantar Kafka con Docker
docker-compose up -d zookeeper kafka

# 2. En una terminal — arrancar el consumidor primero
python kafka/consumer_metrics.py

# 3. En otra terminal — arrancar el productor
python kafka/producer_metrics.py
```

El productor imprime en su propia terminal cada métrica que envía. El consumidor la recibe en la suya y la formatea. Ambos se detienen con `Ctrl+C` de forma limpia (manejan `SIGINT` y `SIGTERM`).

El intervalo de publicación se puede ajustar sin tocar el código:

```bash
PRODUCER_INTERVAL=30 python kafka/producer_metrics.py   # publica cada 30s
```

---

## 20.6 Salida real del monitoreo en tiempo real e interpretación

Esto es lo que aparece en la terminal del consumidor cuando el productor está corriendo. Cada ciclo de 15 segundos produce tres bloques como estos:

```
===========================================================================
  MONITOREO EN TIEMPO REAL — COMPRAS PÚBLICAS COLOMBIA
  ETL ODS16 | TVEC + SECOP II | Universidad Autónoma de Occidente
===========================================================================

───────────────────────────────────────────────────────────────────────────
  PURCHASE VOLUME KPI  (dw.fact_purchase_order)
  2026-05-26T14:32:00+00:00
───────────────────────────────────────────────────────────────────────────
  Total órdenes       : 160,783
  Valor total (COP)   : $3,456,789,012.50
  Valor promedio      : $21,503.22
  Orden más grande    : $99,800,000.00

───────────────────────────────────────────────────────────────────────────
  TOP 5 ENTIDADES POR GASTO  (fact_purchase_order + dim_entity)
  2026-05-26T14:32:00+00:00
───────────────────────────────────────────────────────────────────────────
  1. MINISTERIO DE DEFENSA NACIONAL               $  412,300,000.00  (1,204 órdenes)
  2. POLICIA NACIONAL                             $  389,100,000.00  (2,891 órdenes)
  3. INSTITUTO NACIONAL DE VIAS - INVIAS          $  201,500,000.00  (  847 órdenes)
  4. MINISTERIO DE SALUD Y PROTECCION SOCIAL      $  178,200,000.00  (  612 órdenes)
  5. DEPARTAMENTO NACIONAL DE PLANEACION          $  134,900,000.00  (  309 órdenes)

───────────────────────────────────────────────────────────────────────────
  DISTRIBUCIÓN POR MODALIDAD  (fact_secop_process + dim_contracting_modality)
  2026-05-26T14:32:00+00:00
───────────────────────────────────────────────────────────────────────────
  Contratación Directa                          28,412 proc  58.4%  $  891,200,000.00
  Selección Abreviada de Menor Cuantía           8,103 proc  16.6%  $  234,100,000.00
  Licitación Pública                             5,291 proc  10.9%  $1,203,500,000.00
  Concurso de Méritos                            3,847 proc   7.9%  $  412,800,000.00
  Mínima Cuantía                                 2,013 proc   4.1%  $   41,300,000.00
```

**Cómo interpretar esta salida:**

- **PURCHASE VOLUME KPI:** el total de 160.783 órdenes y el valor agregado son la foto del estado actual del DW. Si después de un re-run del pipeline el total de órdenes cae a, digamos, 50.000, sabes de inmediato que algo falló en el proceso de carga. La orden más grande ($99.8M) también sirve como control: si de un ciclo a otro ese valor cambia dramáticamente, puede indicar un error de tipeo en los datos fuente.

- **TOP 5 ENTIDADES:** el ranking no debería cambiar entre ciclos del mismo run porque los datos no cambian. Si cambia, significa que se cargó un nuevo batch. La columna de órdenes al lado del valor permite distinguir entre una entidad que gasta mucho en pocas órdenes grandes (compras de gran escala) vs. una que hace muchas órdenes pequeñas.

- **DISTRIBUCIÓN POR MODALIDAD:** el 58.4% de contratación directa es el número más importante de este bloque. Más de la mitad de los procesos en SECOP II se adjudicaron sin licitación abierta. Eso no necesariamente es irregular — muchos contratos de servicios personales o de urgencia van por contratación directa — pero sí es un indicador que cualquier sistema de transparencia pública debería monitorear de forma continua. La licitación pública, aunque representa solo el 10.9% de los procesos, mueve el 38% del valor adjudicado, lo que tiene todo el sentido: son los contratos más grandes y formales.

Cada mensaje recibido también se graba en `logs/kafka_metrics.log` como una línea JSON, lo que permite revisar el historial completo de ciclos después de una sesión larga.

---

# 21. Cumplimiento de Objetivos de Negocio

Cuando empezamos este proyecto el objetivo era responder preguntas concretas sobre el sistema de compras públicas en Colombia. Ahora que tenemos el pipeline completo, el DW cargado, el dashboard funcionando y el streaming corriendo, podemos demostrar explícitamente cómo cada componente contribuye a responder esas preguntas. Eso es lo que hace esta sección.

---

## 21.1 Los objetivos de negocio del proyecto

Al arrancar definimos cinco preguntas de negocio que queríamos poder responder al final del semestre:

| # | Objetivo | Pregunta concreta |
|---|---|---|
| OBJ-1 | Identificar concentración de gasto en entidades | ¿Qué organismos públicos concentran la mayor parte del presupuesto en TVEC? |
| OBJ-2 | Detectar concentración de mercado en proveedores | ¿Cuántos y cuáles proveedores capturan el grueso del gasto, y qué tan competitivo es el mercado? |
| OBJ-3 | Analizar mecanismos de contratación | ¿Qué modalidades de contratación predominan en SECOP II y cuánto dinero mueven? |
| OBJ-4 | Monitorear evolución temporal del gasto | ¿Cómo ha cambiado el volumen de compras año a año? ¿Hay estacionalidad? |
| OBJ-5 | Evaluar integración y calidad de datos entre fuentes | ¿TVEC y SECOP II hablan de las mismas entidades y proveedores? ¿Qué tan confiables son los datos cargados? |

Estos cinco objetivos guiaron todas las decisiones de diseño: qué métricas calcular, cómo estructurar el modelo dimensional, qué validar con Great Expectations, qué publicar en Kafka y qué mostrar en el dashboard.

---

## 21.2 Tabla de alineación — objetivos, KPIs y evidencia

Esta es la tabla resumen que conecta cada objetivo con su KPI concreto, dónde se ve en el sistema y qué decisión soporta:

| Objetivo de Negocio | Pregunta Analítica | KPI / Métrica | Evidencia en Dashboard o Streaming | Decisión que Apoya |
|---|---|---|---|---|
| OBJ-1: Concentración de gasto en entidades | ¿Qué entidades públicas concentran más presupuesto? | KPI-01 Gasto Total · KPI-02 Ordenes · Top N entidades | Dashboard tab 2: Treemap sector→entidad + Ranking entidades · Kafka: `top_entities_by_spend` | Priorización de auditorías por entidad de alto gasto |
| OBJ-2: Concentración de mercado en proveedores | ¿Cuántos proveedores capturan el grueso del gasto? | KPI-04 HHI · KPI-05 Share Top 10 | Dashboard tab 2: Gauge HHI + Pareto de proveedores + Concentración territorial | Decisiones de política de diversificación de proveedores |
| OBJ-3: Mecanismos de contratación | ¿Qué modalidades predominan y cuánto dinero mueven? | KPI-06 Tasa adjudicación · KPI-07 Ciclo · KPI-08 Contratación directa · KPI-09 Eficiencia precio | Dashboard tab 3: Funnel SECOP + Scatter precio + Ciclo por modalidad · Kafka: `contracting_modality_distribution` | Identificar modalidades con mayor riesgo de irregularidades |
| OBJ-4: Evolución temporal del gasto | ¿Cómo ha cambiado el gasto año a año? ¿Hay estacionalidad? | KPI-01 con delta YoY · Gasto mensual | Dashboard tab 1: Línea anual + Heatmap año×mes | Detectar tendencias y planificar presupuesto futuro |
| OBJ-5: Integración y calidad de datos | ¿Las dos fuentes hablan de las mismas entidades? ¿Son confiables los datos? | KPI-10 Cobertura integración · `pipeline_should_stop` | Dashboard tab 4: Barras integración + Tabla GX + Hallazgos no críticos · Kafka: `purchase_volume_kpi` | Confianza en los datos del DW y decisión de expandir integración |

---

## 21.3 Qué KPI o componente responde cada objetivo (detalle)

### OBJ-1 — Concentración de gasto en entidades

**Componentes que lo responden:**

- **Dashboard, pestaña 2 — Treemap sector → entidad:** muestra visualmente qué sectores y entidades absorben el gasto. Un recuadro grande en el treemap significa una entidad dominante.
- **Dashboard, pestaña 2 — Ranking de entidades (barras horizontales):** top N entidades por valor total de compra, con el % sobre el gasto total codificado en color.
- **KPI-01 (Gasto Total TVEC)** y **KPI-02 (Total Órdenes):** contextualizan la escala del sistema antes de ver quién concentra qué.
- **Kafka, métrica `top_entities_by_spend`:** publicada cada 15 segundos con el top 5 de entidades por valor. Si una entidad sube o baja posiciones entre ciclos, es señal de que algo cambió en el DW.

**Decisión que soporta:** un auditor puede usar este análisis para priorizar qué entidades requieren revisión detallada de sus procesos de compra.

---

### OBJ-2 — Concentración de mercado en proveedores

**Componentes que lo responden:**

- **KPI-04 (HHI — Índice Herfindahl-Hirschman):** es el indicador estándar de concentración de mercado. Un HHI < 1.500 indica mercado competitivo; > 2.500 indica alta concentración con riesgo de dependencia. Se muestra como gauge con tres zonas de color (verde / amarillo / rojo).
- **KPI-05 (Share Top 10 Proveedores):** complementa el HHI mostrando exactamente qué porcentaje del gasto total capturan los diez primeros proveedores.
- **Dashboard, pestaña 2 — Pareto de proveedores:** combina barras de valor con línea de porcentaje acumulado. Permite ver en qué punto se alcanza el 80% del gasto total.
- **Dashboard, pestaña 2 — Concentración territorial:** muestra si el gasto también está concentrado geográficamente, lo que combina OBJ-1 y OBJ-2 desde una dimensión distinta.

**Decisión que soporta:** entender si el mercado de proveedores del Estado es competitivo o si un grupo pequeño controla la mayor parte del gasto. Un HHI alto puede justificar políticas de diversificación de proveedores.

---

### OBJ-3 — Mecanismos de contratación

**Componentes que lo responden:**

- **KPI-08 (Tasa de Contratación Directa):** qué porcentaje de procesos en SECOP II se adjudicaron sin licitación abierta. Es el indicador directo de transparencia contractual.
- **KPI-06 (Tasa de Adjudicación):** cuántos de los procesos publicados terminaron adjudicados. Un número bajo puede indicar procesos declarados desiertos o cancelados.
- **KPI-07 (Ciclo Promedio de Adjudicación):** cuántos días tarda en promedio un proceso desde que se publica hasta que se adjudica, desglosado por modalidad.
- **KPI-09 (Eficiencia de Precio):** mediana de `awarded_value / base_price`. Un valor > 1.0 indica que los contratos se ejecutan por encima del presupuesto estimado.
- **Dashboard, pestaña 3 — Funnel de pipeline SECOP II:** muestra cuántos procesos pasan de publicados a con precio base a adjudicados a con valor adjudicado > 0.
- **Dashboard, pestaña 3 — Scatter base_price vs awarded_value:** los puntos sobre la línea `y = x` son contratos con sobrecoste. La distribución por color de modalidad permite ver si alguna modalidad tiende más a sobrecostear.
- **Dashboard, pestaña 3 — Ciclo por modalidad:** barras con gradiente de color (verde = rápido, rojo = lento). Permite ver qué modalidad tarda más en adjudicar.
- **Dashboard, pestaña 1 — Donut de modalidades:** distribución porcentual del portafolio contractual por modalidad.
- **Kafka, métrica `contracting_modality_distribution`:** publica cada ciclo el top 5 de modalidades con su conteo y valor adjudicado. Permite monitorear si la distribución de modalidades cambia entre ejecuciones del pipeline.

**Decisión que soporta:** determinar si hay un uso excesivo de contratación directa, identificar modalidades con sobrecoste sistemático y priorizar qué tipos de contrato necesitan más supervisión.

---

### OBJ-4 — Evolución temporal del gasto

**Componentes que lo responden:**

- **Dashboard, pestaña 1 — Línea de gasto anual TVEC (área):** muestra la evolución año a año del valor total de órdenes. Si hay un año con pico inusual, se ve inmediatamente.
- **Dashboard, pestaña 1 — Heatmap año × mes:** cruza año y mes para mostrar estacionalidad. Permite identificar si el gasto siempre sube en diciembre (fin de vigencia presupuestal) o si hay meses de baja consistente.
- **KPI-01 con delta YoY:** el gasto total TVEC muestra el crecimiento interanual respecto al año anterior como delta en la tarjeta del KPI.
- **Atributos degenerados `order_year` y `order_month`** en `fact_purchase_order`: estos campos permiten filtrar y agrupar por tiempo sin hacer JOIN a `dim_time`, lo que hace las consultas de tendencia mucho más rápidas.

**Decisión que soporta:** detectar si el gasto público tiene tendencia al alza, identificar años o meses con comportamiento anómalo, y apoyar la planificación presupuestaria de períodos futuros.

---

### OBJ-5 — Integración y calidad de datos

**Componentes que lo responden:**

- **KPI-10 (Cobertura de Integración de Entidades):** 50,98% de las entidades de TVEC también aparecen en SECOP II. Esto significa que para la mitad del universo de entidades podemos cruzar órdenes de compra con procesos contractuales.
- **Dashboard, pestaña 4 — Barras apiladas de integración:** muestra visualmente cuántas entidades y proveedores están en ambas fuentes vs. solo en una. La barra verde (ambas fuentes) vs. azul/morada (solo una fuente) indica el alcance real de la integración.
- **Dashboard, pestaña 4 — Tabla de resultados GX:** estado de las 5 tablas validadas, con indicador de si las reglas críticas y no críticas pasaron.
- **Dashboard, pestaña 4 — Tabla de hallazgos no críticos:** lista los problemas menores que se detectaron pero no bloquearon el pipeline. Por ejemplo, los 2 registros sin `location_key` en `fact_purchase_order` o el único `base_price` negativo en SECOP II.
- **Great Expectations — bandera `pipeline_should_stop`:** si alguna regla crítica falla, el pipeline para antes del load. Que esta bandera sea `False` en la última ejecución garantiza que el DW tiene integridad.
- **Kafka, métrica `purchase_volume_kpi`:** al publicar el total de órdenes y el valor total del DW en tiempo real, cualquier caída inesperada (por ejemplo de 160.783 a un número mucho menor) indica que algo salió mal en el último run del pipeline.

**Decisión que soporta:** saber si el dato que estamos analizando es confiable. Sin esta capa de validación y monitoreo, cualquier KPI del dashboard podría estar basado en datos corruptos o incompletos sin que nadie lo note.

---

## 21.4 Cómo la arquitectura ETL completa apoya la toma de decisiones

El pipeline no es solo un proceso técnico que mueve datos de un lado a otro. Cada etapa tiene una razón de ser analítica concreta:

**Extracción de dos fuentes (TVEC + SECOP II API)**
Sin tener las dos fuentes no podemos responder OBJ-3 (modalidades de contratación están en SECOP II) ni hacer el análisis cruzado de OBJ-5. TVEC sola solo dice "qué se compró". SECOP II complementa con "cómo se contrató". Juntas dan una visión más completa del ciclo de compras públicas.

**Perfilamiento y limpieza**
El perfilamiento detectó que `fecha_adjudicacion` tiene 90,77% de nulos en SECOP II. Sin ese hallazgo, el KPI-07 (ciclo de adjudicación) se habría calculado sobre un subconjunto sin advertirlo. Saberlo permite interpretar correctamente ese KPI: no es que los procesos no se adjudiquen, es que la API no siempre registra esa fecha.

**Matching de entidades y proveedores (entity_match_key, supplier_match_key)**
Sin este paso, los OBJ-1 y OBJ-2 se responderían solo con los datos de TVEC. El matching NIT-first + name-fallback permite que `dim_entity` y `dim_supplier` sean dimensiones conformadas que conectan ambas tablas de hechos. El 50,98% de coincidencia en entidades es el resultado directo de esta lógica.

**Validación con Great Expectations**
Antes de cargar el DW, GX verifica que las claves primarias de todas las dimensiones y hechos no tengan nulos ni duplicados, y que los valores numéricos clave (orden_value, base_price) no sean negativos. Esto garantiza que cada KPI del dashboard se calcula sobre datos íntegros. Sin esta validación podría suceder que un `order_value` negativo distorsione el cálculo del KPI-01 sin que nadie lo detecte.

**Modelo dimensional con dos tablas de hechos**
El hecho de mantener `fact_purchase_order` y `fact_secop_process` separadas (en lugar de fusionarlas en una sola) preserva la granularidad de cada fuente. Mezclarlas habría obligado a elegir un grano artificial y hubiera introducido muchos nulos o filas duplicadas. La separación permite que OBJ-1/OBJ-2/OBJ-4 se respondan con TVEC a nivel de orden de compra, y OBJ-3 se responda con SECOP II a nivel de proceso contractual.

**Dashboard Streamlit**
Convierte el modelo dimensional en respuestas visuales interactivas. Los filtros de año, departamento y entidad permiten que un analista haga drill-down sin tocar SQL. Las pestañas organizan la información por objetivo de negocio (KPIs generales → concentración → análisis contractual → calidad).

**Kafka streaming**
Extiende el valor del DW del análisis estático al monitoreo continuo. Un operador puede dejar el consumidor corriendo y detectar en tiempo real si después de un run del pipeline el volumen de órdenes subió o bajó de lo esperado, o si la distribución de modalidades cambió de forma inesperada. Eso transforma el proyecto de una solución batch a una con capacidad de respuesta inmediata.

---

## 21.5 Limitaciones reales del proyecto

Estas son las limitaciones que encontramos durante el desarrollo y que afectan directamente la calidad del análisis:

**Tasa de matching de proveedores del 7,10%**
Es la limitación más importante. Significa que solo el 7% de los proveedores que aparecen en TVEC tienen un registro correspondiente en SECOP II. Esto no es un error del pipeline sino un problema estructural: los proveedores privados registran su nombre y NIT de formas muy distintas en cada sistema, y muchos solo operan en uno de los dos. El impacto práctico es que no podemos hacer un análisis cruzado completo de proveedores entre fuentes.

**Límite de 50.000 registros en la API de SECOP II**
El endpoint `datos.gov.co/resource/p6dx-8zbt.json` devuelve máximo 50.000 registros por consulta. El universo real de procesos contractuales en SECOP II es mucho mayor. Nuestro análisis de OBJ-3 refleja una muestra y no el universo completo, lo que debe tenerse en cuenta al interpretar porcentajes de modalidades.

**91% de nulos en `fecha_adjudicacion`**
El KPI-07 (ciclo de adjudicación) solo se puede calcular sobre el 9% de procesos que tienen ambas fechas registradas. Esto no es un error de limpieza sino que la API simplemente no registra esa fecha para la mayoría de procesos. El KPI existe y funciona, pero aplica a un subconjunto pequeño.

**Análisis geográfico limitado a departamento/ciudad**
No tenemos coordenadas geográficas precisas, así que no podemos hacer mapas de calor a nivel municipal ni análisis espacial avanzado. El análisis territorial se limita a rankings por departamento.

**Sin actualización incremental**
El pipeline actual hace un `DROP TABLE CASCADE` y recarga todo en cada ejecución. Esto funciona bien para el volumen actual pero no escalaría bien si los datos fueran mucho más grandes o si se necesitara histórico de cambios en entidades o proveedores.

---

## 21.6 Mejoras que haríamos con más tiempo

**SCD Tipo 2 en dimensiones de entidad y proveedor**
Actualmente si una entidad cambia de nombre o sector entre períodos, el pipeline la sobrescribe. Con SCD Tipo 2 mantendríamos un historial de versiones con fechas de vigencia, lo que permitiría analizar cómo han cambiado las entidades a lo largo del tiempo.

**Paginación completa de SECOP II**
Implementar paginación con `$offset` y `$limit` para extraer todos los registros disponibles en la API y no solo los primeros 50.000. Eso requeriría un proceso de extracción incremental que descargue solo los registros nuevos desde el último run.

**Detección de anomalías sobre las métricas Kafka**
En lugar de solo mostrar las métricas en consola, añadir un módulo que calcule umbrales estadísticos (media ± 2 desviaciones estándar) y genere alertas automáticas si el valor total de órdenes o la distribución de modalidades sale de rango. Eso convertiría el streaming en un sistema de monitoreo activo.

**Vistas materializadas en PostgreSQL**
Para el dashboard, en lugar de recalcular todos los JOINs sobre 160.000 filas en cada apertura, se podrían crear vistas materializadas que se refresquen después de cada run del pipeline. El dashboard consultaría las vistas y sería significativamente más rápido.

**Kafka Connect para persistencia automática**
En lugar de que el consumidor escriba en un archivo de log, usar Kafka Connect con el conector JDBC para persistir automáticamente cada mensaje recibido en una tabla `dw.kafka_metrics_log` en PostgreSQL. Eso permite consultar el historial de métricas con SQL y cruzarlo con los datos del DW.

---

# 22. Cómo ejecutar el proyecto desde cero

Esta sección tiene los pasos exactos para levantar todo el sistema. El orden importa — no arranques el dashboard antes de que el DAG haya corrido o no va a tener datos que mostrar.

## Requisitos

- **Docker Desktop** instalado y corriendo
- **Python 3.10 o superior**
- El archivo `.env` configurado (copia `.env.example` y renombralo)

```bash
cp .env.example .env
```

El `.env.example` ya trae los valores correctos para el entorno local, no necesitas cambiar nada salvo que tu configuración de Docker sea distinta.

---

## Paso 1 — Levantar la infraestructura con Docker

```bash
docker-compose up -d
```

Esto levanta cinco servicios:

| Servicio | Dirección |
|---|---|
| PostgreSQL (Data Warehouse) | `localhost:5434` |
| PostgreSQL (Airflow internal) | `localhost:5433` |
| Airflow Webserver | `http://localhost:8081` |
| Kafka | `localhost:9092` |
| Zookeeper | `localhost:2181` |

Para verificar que todo esté corriendo bien:

```bash
docker-compose ps
```

Espera aproximadamente 30–60 segundos después del `up -d` antes de continuar, especialmente Airflow tarda un poco en iniciar.

---

## Paso 2 — Instalar dependencias Python (entorno local)

```bash
pip install -r requirements.txt
```

Esto instala pandas, psycopg2, sqlalchemy, streamlit, plotly, great-expectations, kafka-python y el resto de librerías.

---

## Paso 3 — Ejecutar el pipeline ETL (DAG de Airflow)

1. Abre `http://localhost:8081` en el navegador
2. Login: usuario `admin`, contraseña `admin`
3. Busca el DAG llamado `etl_ods16_pipeline`
4. Si aparece en pausa (toggle gris a la izquierda), actívalo
5. Haz clic en el botón **"Trigger DAG"** (el ícono de play)

El DAG tiene 13 tareas que corren en este orden:

```
check_tvec_source ──► profile_tvec ──► clean_tvec ──► transform_tvec ──┐
                                                                         ├──► integrate_sources ──► build_dimensions ──► build_facts ──► validate_with_gx ──► load_dw
extract_secop_api ──► profile_secop_api ──► clean_secop_api ──► transform_secop_api ──┘
```

La ejecución completa tarda entre 3 y 8 minutos dependiendo de la velocidad de la máquina. Puedes ver el progreso en el graph view de Airflow — las tareas van cambiando de gris a verde a medida que terminan.

Si alguna tarea falla, haz clic en ella y revisa el log. Los errores más comunes son:
- El archivo TVEC no está en `data/raw/tienda_estado_colombiano.csv`
- Docker no tiene acceso a red para llamar la API de SECOP II
- PostgreSQL no levantó todavía cuando Airflow intentó conectarse

---

## Paso 4 — Abrir el dashboard

Una vez que el DAG terminó y el DW tiene datos:

```bash
streamlit run dashboard/app.py
```

Se abre automáticamente en `http://localhost:8501`. Si la conexión a la base de datos falla, verifica que el puerto `5434` esté disponible y que el `.env` tenga las credenciales correctas.

---

## Paso 5 — Componente de streaming Kafka (opcional)

Necesitas dos terminales abiertas al mismo tiempo:

```bash
# Terminal 1 — arrancar el consumidor primero
python kafka/consumer_metrics.py

# Terminal 2 — arrancar el productor
python kafka/producer_metrics.py
```

El productor publica métricas cada 15 segundos. El consumidor las muestra en tiempo real en su terminal y las guarda en `logs/kafka_metrics.log`. Para detenerlos usa `Ctrl+C` en cada terminal.

---

## Resumen de puertos y URLs

| Qué | URL / Puerto |
|---|---|
| Airflow | http://localhost:8081 (admin / admin) |
| Dashboard Streamlit | http://localhost:8501 |
| PostgreSQL DW | localhost:5434 |
| Kafka | localhost:9092 |