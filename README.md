# Analítica de Compras Públicas en Colombia
## Segunda Entrega – Pipeline ETL Automatizado con Integración de API, Great Expectations, Airflow y Dashboard Ejecutivo

**Estudiante:** Juan Sebastian Lozano Diaz  
**Asignatura:** ETL  
**Programa:** Ingeniería de Datos e Inteligencia Artificial  

---

# 1. Introducción

En esta segunda entrega desarrollé una versión mucho más completa del proyecto trabajado en la primera fase. La idea ya no fue solamente transformar un dataset y cargarlo a un modelo analítico, sino construir una solución de ingeniería de datos más cercana a un escenario real: integrar una nueva fuente externa por API, validar la calidad del dato antes de cargarlo, automatizar el pipeline con Airflow, materializar el modelo dimensional en PostgreSQL y presentar los resultados en un dashboard ejecutivo.

El proyecto se centra en el análisis de compras públicas en Colombia a partir de dos fuentes complementarias:

- **TVEC (Tienda Virtual del Estado Colombiano)** como fuente principal de órdenes de compra.
- **SECOP II API** como fuente externa para enriquecer el análisis con información de procesos de contratación, modalidades, adjudicación, tipos de contrato y datos adicionales de entidades y proveedores.

Con esto, el proyecto pasó de ser un ejercicio ETL tradicional a una solución analítica mucho más robusta, donde se combinan extracción, integración, validación, orquestación y visualización.

---

# 2. Objetivo General

Construir un pipeline ETL automatizado para el análisis de compras públicas en Colombia, integrando TVEC y SECOP II, validando la calidad del dato con Great Expectations, orquestando el flujo con Airflow, cargando el resultado en un Data Warehouse y consumiéndolo desde un dashboard ejecutivo.

---

# 3. Objetivos Específicos

- Reutilizar y mejorar la solución construida en la primera entrega.
- Integrar una fuente externa mediante API para enriquecer el análisis del dominio de contratación pública.
- Diseñar un flujo ETL reproducible, modular y automatizado.
- Validar el dataset analítico antes del load mediante reglas críticas y no críticas con Great Expectations.
- Construir un modelo dimensional que soporte dos perspectivas analíticas: órdenes de compra y procesos de contratación.
- Cargar el modelo final en PostgreSQL.
- Exponer los principales hallazgos del proyecto a través de un dashboard ejecutivo en Streamlit.

---

# 4. Descripción del Problema

Las compras públicas generan una gran cantidad de información, pero muchas veces los datos se encuentran dispersos en diferentes fuentes y no están listos para análisis inmediato. En este proyecto el reto fue integrar dos fuentes públicas relacionadas, pero con diferente granularidad:

- una fuente orientada a **órdenes de compra**
- y otra orientada a **procesos de contratación**

El desafío principal no fue solo limpiarlas, sino también:
- homologar identificadores,
- normalizar nombres,
- definir una estrategia de matching,
- garantizar la calidad del dato,
- preservar la granularidad de cada hecho,
- y convertir todo eso en una capa analítica útil para toma de decisiones.

---

# 5. Fuentes de Datos

## 5.1 Fuente principal: TVEC

La fuente principal reutilizada desde la primera entrega corresponde al dataset de la **Tienda Virtual del Estado Colombiano (TVEC)**. Esta fuente contiene información de órdenes de compra y sirve como base transaccional principal del proyecto.

### Aporte principal de TVEC
TVEC permite responder preguntas como:
- qué entidades compran más,
- qué proveedores concentran más valor,
- cómo evolucen las compras en el tiempo,
- qué agregaciones o mecanismos concentran más gasto.

TVEC fue la base para construir la tabla de hechos `fact_purchase_order`.

---

## 5.2 Fuente externa: SECOP II API

La segunda fuente utilizada fue la **API pública de SECOP II**, consultada desde el portal de datos abiertos.

### Endpoint utilizado
`https://www.datos.gov.co/resource/p6dx-8zbt.json`

### Razón de selección
Esta API fue seleccionada porque:
- pertenece al mismo dominio temático del proyecto,
- complementa muy bien la información de TVEC,
- permite ampliar el análisis desde el nivel de orden de compra hacia el nivel de proceso contractual,
- aporta variables clave que no estaban en la fuente principal.

### Variables de valor analítico que aporta SECOP II
- modalidad de contratación
- estado del proceso
- valor base
- valor adjudicado
- tipo de contrato
- subtipo de contrato
- proveedor adjudicado
- fechas de publicación y adjudicación

### Valor agregado de la API
La integración de SECOP II permitió que el proyecto dejara de ver solo “qué se compró” y pasara también a analizar “cómo se contrató”, “bajo qué modalidad”, “qué tipo de contrato predominó” y “qué tanto se puede integrar la información entre ambas fuentes”.

---

# 6. Perfilamiento de Datos

## 6.1 Perfilamiento de TVEC

El perfilamiento de TVEC permitió revisar el estado inicial de la fuente y entender qué problemas debían resolverse antes de integrarla al modelo.

### Hallazgos principales
- necesidad de estandarización en nombres de entidades y proveedores,
- presencia de valores nulos en campos clave de identificación,
- requerimiento de normalización de tipos de datos,
- necesidad de controlar duplicados bajo la lógica del grano analítico.

### Resultado final de transformación TVEC
- Filas de entrada: **160.784**
- Filas finales transformadas: **160.783**
- Registros eliminados por falta de `entity_match_key`: **1**
- Duplicados por llave de negocio en el hecho final: **0**

Ese único registro removido no tenía información suficiente para asociarlo de manera consistente a una entidad, por lo tanto no era analíticamente confiable para el modelo.

---

## 6.2 Perfilamiento de SECOP II

El perfilamiento de SECOP II se enfocó en revisar calidad, consistencia y preparación para integración.

### Hallazgos principales
- fechas en múltiples columnas con disponibilidad parcial,
- necesidad de homogeneizar identificadores y nombres,
- campos monetarios que requerían conversión numérica,
- registros sin fecha de publicación útil para el análisis temporal,
- disponibilidad irregular de información de proveedores.

### Resultado final de transformación SECOP II
- Filas extraídas desde la API: **50.000**
- Filas finales transformadas: **49.567**
- Registros removidos por falta de `publication_date`: **433**
- Duplicados por llave de negocio en el hecho final: **0**

La eliminación de esos registros se justificó porque la fecha de publicación es un atributo crítico dentro del modelo analítico y su ausencia afecta la consistencia temporal del hecho.

---

# 7. Estrategia de Integración

Uno de los puntos más importantes del proyecto fue definir una estrategia de integración realista entre TVEC y SECOP II. No se trataba de unir dos archivos idénticos, sino de integrar dos fuentes del mismo dominio con estructuras y granularidades distintas.

## 7.1 Enfoque de integración

La integración se trabajó principalmente a dos niveles:

- **Entidad**
- **Proveedor**

### Integración de entidades
Para las entidades se construyó un `entity_match_key` bajo esta prioridad:

1. usar `entity_nit` cuando estuviera disponible,
2. en caso contrario, usar el nombre normalizado de la entidad.

### Integración de proveedores
Para los proveedores se construyó un `supplier_match_key` bajo esta prioridad:

1. usar `supplier_nit` cuando estuviera disponible,
2. en caso contrario, usar el nombre normalizado del proveedor.

---

## 7.2 Reglas de normalización usadas para el matching

Para mejorar la integración se aplicaron reglas como:

- convertir texto a mayúsculas,
- eliminar tildes y caracteres especiales,
- limpiar espacios innecesarios,
- estandarizar NIT como campo numérico normalizado,
- remover registros imposibles de mapear analíticamente.

---

## 7.3 Resultados de integración

### Integración de entidades
- Entidades únicas TVEC: **2.391**
- Entidades únicas SECOP II: **4.778**
- Entidades coincidentes: **1.219**
- Tasa de match de entidades sobre TVEC: **50,98%**
- Tasa de match de entidades sobre SECOP II: **25,51%**

### Integración de proveedores
- Proveedores únicos TVEC: **1.353**
- Proveedores únicos SECOP II: **3.664**
- Proveedores coincidentes: **96**
- Tasa de match de proveedores sobre TVEC: **7,10%**
- Tasa de match de proveedores sobre SECOP II: **2,62%**

### Interpretación
La integración de entidades fue claramente más fuerte que la de proveedores. Esto tiene sentido porque las entidades públicas suelen tener identificadores más estables y mejores niveles de estandarización que los proveedores, los cuales presentan más variabilidad entre fuentes.

---

# 8. Diseño del Modelo Dimensional

## 8.1 Decisión de modelado

El modelo dimensional de la primera entrega fue reutilizado y refinado. En vez de reemplazarlo, se extendió para incorporar la nueva fuente externa y soportar una arquitectura analítica más completa.

El resultado fue un modelo con dos tablas de hechos complementarias y varias dimensiones compartidas.

---

## 8.2 Definición del grano

### `fact_purchase_order`
**Grano:** una fila por cada orden de compra transformada y única proveniente de TVEC.

### `fact_secop_process`
**Grano:** una fila por cada proceso contractual transformado y único proveniente de SECOP II.

Esta decisión fue importante porque evitó forzar una unión artificial entre dos fuentes que no tienen la misma unidad de análisis.

---

## 8.3 Dimensiones construidas

El modelo final quedó conformado por estas dimensiones:

- `dim_time`
- `dim_entity`
- `dim_supplier`
- `dim_status`
- `dim_aggregation`
- `dim_location`
- `dim_contracting_modality`
- `dim_contract_type`

### Cantidad final de registros por dimensión
- `dim_time`: **4.604**
- `dim_entity`: **5.950**
- `dim_supplier`: **4.921**
- `dim_status`: **15**
- `dim_aggregation`: **239**
- `dim_location`: **2.813**
- `dim_contracting_modality`: **48**
- `dim_contract_type`: **25**

---

## 8.4 Tablas de hechos

- `fact_purchase_order`: **160.783** registros
- `fact_secop_process`: **49.567** registros

### Control de duplicados
- duplicados por llave de negocio en `fact_purchase_order`: **0**
- duplicados por llave de negocio en `fact_secop_process`: **0**

---

## 8.5 Cómo impactó la API al modelo
La integración de SECOP II generó mejoras claras en el modelo:

- se añadió una segunda fact table,
- se incorporaron nuevas dimensiones relacionadas con contratación,
- se enriquecieron dimensiones ya existentes,
- se mejoró la lectura analítica del dominio público,
- se amplió el alcance del dashboard y del análisis final.

---

# 9. Lógica de Transformación

Durante el proceso ETL se aplicaron transformaciones orientadas a garantizar consistencia, integración y utilidad analítica.

## Principales transformaciones aplicadas
- normalización de texto,
- eliminación de tildes y caracteres especiales,
- unificación de nombres,
- estandarización de NIT,
- parsing de fechas,
- conversión numérica de campos monetarios,
- construcción de llaves de matching,
- construcción de llaves hash de negocio,
- remoción de duplicados,
- exclusión de registros analíticamente inválidos.

---

# 10. Supuestos del Proyecto

Para construir el modelo fue necesario asumir lo siguiente:

- el NIT tiene prioridad sobre el nombre al momento de integrar entidades y proveedores,
- una fila TVEC sin posibilidad de construir `entity_match_key` no puede entrar al modelo,
- una fila SECOP II sin `publication_date` no puede entrar al modelo,
- un proceso no adjudicado puede no tener `award_date`,
- las reglas no críticas pueden dejar observaciones registradas sin detener el pipeline,
- la consistencia del grano y de las llaves críticas está por encima de la completitud total.

---

# 11. Estrategia de Validación con Great Expectations

## 11.1 Enfoque

Se implementó una capa de validación con **Great Expectations** después de la transformación y antes de la carga al Data Warehouse.

Esta validación fue diseñada para que el pipeline no dependa únicamente de que “el código corra”, sino de que el resultado cumpla condiciones mínimas de calidad.

---

## 11.2 Tipos de reglas

### Reglas críticas
Se usaron para validar:
- unicidad de llaves de negocio,
- no nulidad de llaves importantes,
- presencia de referencias obligatorias,
- consistencia de campos temporales,
- valores numéricos válidos.

### Reglas no críticas
Se usaron para registrar:
- completitud parcial,
- campos informativos no obligatorios,
- observaciones útiles para seguimiento de calidad, pero que no rompen el modelo.

---

## 11.3 Tablas validadas
- `dim_time`
- `dim_entity`
- `dim_supplier`
- `fact_purchase_order`
- `fact_secop_process`

---

## 11.4 Resultado final de la validación

Resultado final de GX:

- **`pipeline_should_stop = False`**

### Lectura del resultado
Esto significa que las validaciones críticas del dataset analítico fueron aprobadas y que el pipeline puede continuar al load sin comprometer la integridad del modelo.

---

# 12. Explicación del Pipeline ETL

El pipeline final sigue este flujo:

1. verificación de fuente TVEC
2. extracción de SECOP II API
3. perfilamiento de ambas fuentes
4. limpieza de ambas fuentes
5. transformación de TVEC
6. transformación de SECOP II
7. integración de fuentes
8. construcción de dimensiones
9. construcción de hechos
10. validación con Great Expectations
11. carga al Data Warehouse
12. consumo analítico en dashboard

Este flujo asegura que el dato no se carga por simple disponibilidad, sino solo después de transformarse y validarse.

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

# 15. Dashboard Ejecutivo

El dashboard final fue desarrollado en **Streamlit** y diseñado con una lógica ejecutiva, visual e interactiva. La idea no fue simplemente mostrar gráficas, sino construir una interfaz que permitiera interpretar el comportamiento de las compras públicas de forma clara, rápida y útil.

## 15.1 Enfoque del dashboard

El tablero fue construido para que cualquier usuario pueda navegar la información desde tres perspectivas:

- una visión general del comportamiento de compra,
- una visión enfocada en entidades, proveedores y concentración del valor,
- y una visión técnica sobre integración y calidad de los datos.

Además, el dashboard incluye filtros de interacción por:

- año,
- entidad,
- proveedor,
- y número de elementos mostrados en rankings.

Esto permite que la exploración no sea estática, sino dinámica y adaptable a diferentes escenarios de análisis.

## 15.2 Secciones del dashboard

### 1. Resumen Ejecutivo
Esta sección presenta una vista rápida del comportamiento general del sistema de compras públicas analizado.

### 2. Inteligencia de Compras y Proveedores
Esta sección profundiza en concentración del gasto, entidades líderes, proveedores relevantes, agregaciones y distribución territorial.

### 3. Integración y Calidad de Datos
Esta sección muestra el valor técnico del proyecto: matching entre fuentes, cobertura de integración y estado de validación del pipeline.

## 15.3 KPIs principales

El dashboard presenta indicadores clave como:

- Órdenes TVEC
- Procesos SECOP II
- Valor total TVEC
- Valor adjudicado SECOP II
- Valor base SECOP II
- Valor promedio por orden TVEC
- Entidades integradas
- Proveedores integrados
- Tasa de integración de entidades

## 15.4 Visualizaciones principales

Entre las visualizaciones más importantes se encuentran:

- evolución del valor total TVEC por año,
- top entidades por valor de compra,
- top proveedores por valor de compra,
- modalidades más frecuentes en SECOP II,
- agregaciones por valor,
- tipos de contrato por valor adjudicado,
- ciudades con mayor concentración de valor,
- cobertura de integración de entidades y proveedores,
- resumen de validación con Great Expectations.

## 15.5 Enfoque de valor

Más allá del diseño visual, el dashboard busca responder preguntas de negocio y de gestión pública, por ejemplo:

- ¿quién compra más?
- ¿quién vende más?
- ¿dónde se concentra el valor?
- ¿cómo se comporta la contratación por modalidad?
- ¿qué tan bien integran las dos fuentes?

Esto le da al tablero una utilidad analítica real y no solo descriptiva.

---

# 16. Insights Relevantes

A partir del modelo final y del dashboard construido, se identificaron varios hallazgos importantes:

## Insight 1. Existe concentración del gasto en un grupo reducido de entidades

El análisis muestra que unas pocas entidades concentran una parte considerable del valor total de compra. Esto permite identificar actores institucionales con alto peso dentro del ecosistema de contratación pública.

## Insight 2. También existe concentración de valor en determinados proveedores

El ranking de proveedores evidencia que algunos actores capturan una participación importante del valor registrado en TVEC. Este hallazgo es útil para analizar concentración de mercado y dependencia frente a ciertos proveedores.

## Insight 3. Las entidades se integran mucho mejor que los proveedores

La tasa de integración de entidades fue de **50,98% sobre TVEC**, mientras que la de proveedores fue de **7,10%**. Esto muestra que las entidades públicas tienen mejores condiciones de estandarización que los proveedores entre fuentes heterogéneas.

## Insight 4. La calidad crítica del dato quedó controlada

Great Expectations finalizó con `pipeline_should_stop = False`, lo que indica que las reglas críticas del modelo fueron aprobadas y que la carga al Data Warehouse se hizo sobre una base analítica consistente.

## Insight 5. La API sí aportó valor analítico real

La integración de SECOP II permitió ampliar el análisis hacia variables que no estaban disponibles en la fuente principal, como:

- modalidades de contratación,
- tipos de contrato,
- estados de proceso,
- valores base y adjudicados,
- y nivel de integración entre fuentes.

Esto demuestra que la API no se agregó solo por cumplir el requisito, sino porque realmente enriqueció el modelo.

---

# 17. Stack Tecnológico

| Capa | Herramienta | Propósito |
|---|---|---|
| Orquestación | Apache Airflow | Automatización, secuenciación y control del pipeline |
| Fuente principal | TVEC | Base operativa de órdenes de compra |
| Fuente externa | SECOP II API | Enriquecimiento de información contractual |
| Transformación | Python + Pandas | Limpieza, transformación, matching e integración |
| Validación | Great Expectations | Reglas de calidad antes del load |
| Almacenamiento | PostgreSQL | Materialización del Data Warehouse |
| Visualización | Streamlit + Plotly | Dashboard ejecutivo e interactivo |
| Contenerización | Docker | Ejecución reproducible de servicios y componentes |
| Versionamiento | GitHub | Organización, trazabilidad y entrega del proyecto |

---

# 18. Conclusión

Esta segunda entrega permitió llevar el proyecto a un nivel mucho más completo que la primera fase. Ya no se trata solamente de transformar un dataset, sino de construir una solución donde cada capa tiene una función clara: extracción, limpieza, integración, validación, modelado, carga y visualización.

Desde mi punto de vista, lo más valioso del proyecto fue que todas las partes quedaron conectadas de manera coherente:

- la extracción alimenta la transformación,
- la transformación alimenta la integración,
- la integración alimenta el modelo dimensional,
- el modelo pasa por validación,
- la validación permite el load,
- y el resultado final se consume desde un dashboard entendible e interactivo.

Eso hace que el proyecto no se quede en un ejercicio académico aislado, sino que se acerque mucho más a una solución real de ingeniería y analítica de datos.

---

# 19. Estructura del Repositorio

```text
ETL_PROJECT_ODS16_CORTE2/
│
├── dags/
│   └── etl_ods16_pipeline.py
│
├── dashboard/
│   └── app.py
│
├── data/
│   ├── api/
│   ├── processed/
│   │   └── dw/
│   ├── raw/
│   └── staging/
│
├── great_expectations/
│
├── reports/
│   ├── profiling/
│   └── validation/
│
├── src/
│   ├── clean/
│   ├── extract/
│   ├── load/
│   ├── profile/
│   ├── transform/
│   ├── utils/
│   └── validate/
│
├── .streamlit/
│   └── config.toml
│
├── docker-compose.yml
├── Dockerfile
├── requirements-docker.txt
└── README.md

# 20. Modelo Dimensional Final

    DIM_TIME {
        int time_key PK
        date full_date
        int year
        int month
        int day
        int quarter
    }

    DIM_ENTITY {
        int entity_key PK
        string entity_match_key
        string entity_name
        string entity_nit
        string entity_sector
        string entity_branch
        string entity_department
        string entity_city
        boolean appears_in_tvec
        boolean appears_in_secop
    }

    DIM_SUPPLIER {
        int supplier_key PK
        string supplier_match_key
        string supplier_name
        string supplier_nit
        string supplier_economic_activity
        string supplier_department
        string supplier_city
        boolean appears_in_tvec
        boolean appears_in_secop
    }

    DIM_STATUS {
        int status_key PK
        string status_name
    }

    DIM_AGGREGATION {
        int aggregation_key PK
        string aggregation_name
    }

    DIM_LOCATION {
        int location_key PK
        string city
        string department
    }

    DIM_CONTRACTING_MODALITY {
        int modality_key PK
        string contracting_modality
    }

    DIM_CONTRACT_TYPE {
        int contract_type_key PK
        string contract_type
        string contract_subtype
    }

    FACT_PURCHASE_ORDER {
        string purchase_order_key PK
        string order_id
        string order_reference
        int time_key FK
        int entity_key FK
        int supplier_key FK
        int status_key FK
        int aggregation_key FK
        int location_key FK
        numeric order_value
    }

    FACT_SECOP_PROCESS {
        string secop_process_key PK
        string process_id
        string process_reference
        int time_key FK
        int entity_key FK
        int supplier_key FK
        int status_key FK
        int modality_key FK
        int contract_type_key FK
        numeric base_price
        numeric awarded_value
        string adjudicated
    }

    DIM_TIME ||--o{ FACT_PURCHASE_ORDER : fecha_orden
    DIM_ENTITY ||--o{ FACT_PURCHASE_ORDER : entidad
    DIM_SUPPLIER ||--o{ FACT_PURCHASE_ORDER : proveedor
    DIM_STATUS ||--o{ FACT_PURCHASE_ORDER : estado
    DIM_AGGREGATION ||--o{ FACT_PURCHASE_ORDER : agregacion
    DIM_LOCATION ||--o{ FACT_PURCHASE_ORDER : ubicacion

    DIM_TIME ||--o{ FACT_SECOP_PROCESS : fecha_publicacion
    DIM_ENTITY ||--o{ FACT_SECOP_PROCESS : entidad
    DIM_SUPPLIER ||--o{ FACT_SECOP_PROCESS : proveedor
    DIM_STATUS ||--o{ FACT_SECOP_PROCESS : estado
    DIM_CONTRACTING_MODALITY ||--o{ FACT_SECOP_PROCESS : modalidad
    DIM_CONTRACT_TYPE ||--o{ FACT_SECOP_PROCESS : tipo_contrato
```
Este modelo dimensional final extiende la solución de la primera entrega y queda compuesto por dos tablas de hechos y ocho dimensiones compartidas o especializadas.  

- `fact_purchase_order` representa la perspectiva operativa de órdenes de compra provenientes de TVEC.  
- `fact_secop_process` representa la perspectiva de procesos contractuales provenientes de SECOP II.  

Las dimensiones comunes (`dim_time`, `dim_entity`, `dim_supplier` y `dim_status`) permiten analizar ambas fuentes desde una lógica integrada, mientras que las dimensiones `dim_aggregation`, `dim_location`, `dim_contracting_modality` y `dim_contract_type` aportan contexto específico según la naturaleza de cada hecho.  

Esta estructura permite analizar el comportamiento de compra pública desde dos niveles distintos pero complementarios: ejecución de órdenes y comportamiento contractual.