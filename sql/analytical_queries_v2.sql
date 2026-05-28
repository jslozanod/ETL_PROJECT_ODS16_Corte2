-- =============================================================================
-- sql/analytical_queries_v2.sql
-- KPIs y Queries Analíticas — Compras Públicas Colombia
-- ETL ODS16 | TVEC + SECOP II | Universidad Autónoma de Occidente
--
-- Fuente: Data Warehouse PostgreSQL (esquema dw, base etl_dw)
-- Todas las queries usan el esquema dw del Corte 2 (inglés, 2 facts + 8 dims)
-- =============================================================================


-- =============================================================================
-- SECCIÓN 1: KPIs GENERALES (TVEC — fact_purchase_order)
-- =============================================================================

-- KPI-01: Resumen general de órdenes de compra TVEC
SELECT
    COUNT(*)                            AS total_ordenes,
    SUM(order_value)                    AS valor_total_cop,
    AVG(order_value)                    AS valor_promedio_cop,
    PERCENTILE_CONT(0.5)
        WITHIN GROUP (ORDER BY order_value) AS valor_mediana_cop,
    MAX(order_value)                    AS orden_mas_grande_cop,
    MIN(order_year)                     AS anio_inicio,
    MAX(order_year)                     AS anio_fin
FROM dw.fact_purchase_order
WHERE order_value IS NOT NULL
  AND order_value > 0;


-- KPI-02: Gasto total y número de órdenes por año/mes
SELECT
    order_year  AS anio,
    order_month AS mes,
    COUNT(*)    AS num_ordenes,
    SUM(order_value)    AS gasto_total,
    AVG(order_value)    AS ticket_promedio
FROM dw.fact_purchase_order
WHERE order_value IS NOT NULL
GROUP BY order_year, order_month
ORDER BY order_year, order_month;


-- KPI-03: Top 10 entidades por gasto total (TVEC)
SELECT
    de.entity_name                          AS entidad,
    de.entity_sector                        AS sector,
    COUNT(f.purchase_order_key)             AS num_ordenes,
    SUM(f.order_value)                      AS gasto_total,
    AVG(f.order_value)                      AS ticket_promedio,
    ROUND(
        100.0 * SUM(f.order_value) /
        SUM(SUM(f.order_value)) OVER (), 2
    )                                       AS pct_gasto_total
FROM dw.fact_purchase_order f
JOIN dw.dim_entity de ON f.entity_key = de.entity_key
WHERE f.order_value IS NOT NULL
GROUP BY de.entity_name, de.entity_sector
ORDER BY gasto_total DESC
LIMIT 10;


-- KPI-04: Top 10 proveedores por gasto total (TVEC)
SELECT
    ds.supplier_name                        AS proveedor,
    ds.supplier_economic_activity           AS actividad_economica,
    COUNT(f.purchase_order_key)             AS num_ordenes,
    SUM(f.order_value)                      AS gasto_total,
    AVG(f.order_value)                      AS ticket_promedio
FROM dw.fact_purchase_order f
JOIN dw.dim_supplier ds ON f.supplier_key = ds.supplier_key
WHERE f.order_value IS NOT NULL
GROUP BY ds.supplier_name, ds.supplier_economic_activity
ORDER BY gasto_total DESC
LIMIT 10;


-- KPI-05: Distribución de gasto por estado de la orden (TVEC)
SELECT
    ds.status_name                          AS estado,
    COUNT(f.purchase_order_key)             AS num_ordenes,
    SUM(f.order_value)                      AS gasto_total,
    ROUND(
        100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2
    )                                       AS pct_ordenes
FROM dw.fact_purchase_order f
JOIN dw.dim_status ds ON f.status_key = ds.status_key
WHERE ds.status_source = 'TVEC'
GROUP BY ds.status_name
ORDER BY num_ordenes DESC;


-- KPI-06: Concentración de gasto — % del total en Top 10 entidades (TVEC)
WITH total_gasto AS (
    SELECT SUM(order_value) AS total
    FROM dw.fact_purchase_order
    WHERE order_value IS NOT NULL
),
top10 AS (
    SELECT SUM(f.order_value) AS gasto_top10
    FROM (
        SELECT entity_key, SUM(order_value) AS total_val
        FROM dw.fact_purchase_order
        WHERE order_value IS NOT NULL
        GROUP BY entity_key
        ORDER BY total_val DESC
        LIMIT 10
    ) t
    JOIN dw.fact_purchase_order f ON f.entity_key = t.entity_key
    WHERE f.order_value IS NOT NULL
)
SELECT
    top10.gasto_top10                                   AS gasto_top10_entidades,
    total_gasto.total                                   AS gasto_total,
    ROUND(100.0 * top10.gasto_top10 / total_gasto.total, 2) AS pct_concentracion
FROM top10, total_gasto;


-- KPI-07: Distribución geográfica — top 15 departamentos por gasto (TVEC)
SELECT
    dl.department                           AS departamento,
    COUNT(f.purchase_order_key)             AS num_ordenes,
    SUM(f.order_value)                      AS gasto_total
FROM dw.fact_purchase_order f
JOIN dw.dim_location dl ON f.location_key = dl.location_key
WHERE f.order_value IS NOT NULL
  AND dl.department IS NOT NULL
GROUP BY dl.department
ORDER BY gasto_total DESC
LIMIT 15;


-- KPI-08: Señal de fraccionamiento — pares entidad/proveedor con muchas órdenes pequeñas
-- (muchas órdenes de bajo monto pueden indicar fraccionamiento para evadir umbrales)
SELECT
    de.entity_name      AS entidad,
    ds.supplier_name    AS proveedor,
    COUNT(*)            AS num_ordenes,
    AVG(f.order_value)  AS ticket_promedio,
    SUM(f.order_value)  AS gasto_total_par
FROM dw.fact_purchase_order f
JOIN dw.dim_entity   de ON f.entity_key   = de.entity_key
JOIN dw.dim_supplier ds ON f.supplier_key = ds.supplier_key
WHERE f.order_value IS NOT NULL
GROUP BY de.entity_name, ds.supplier_name
HAVING COUNT(*) >= 30
   AND AVG(f.order_value) <= 5000000
ORDER BY num_ordenes DESC, gasto_total_par DESC
LIMIT 20;


-- =============================================================================
-- SECCIÓN 2: KPIs GENERALES (SECOP II — fact_secop_process)
-- =============================================================================

-- KPI-09: Resumen general de procesos de contratación SECOP II
SELECT
    COUNT(*)                AS total_procesos,
    SUM(awarded_value)      AS valor_adjudicado_total,
    AVG(awarded_value)      AS valor_adjudicado_promedio,
    SUM(base_price)         AS precio_base_total,
    COUNT(CASE WHEN adjudicated = 'true' THEN 1 END) AS procesos_adjudicados
FROM dw.fact_secop_process
WHERE awarded_value IS NOT NULL
  AND awarded_value > 0;


-- KPI-10: Distribución por modalidad de contratación (SECOP II)
SELECT
    dcm.contracting_modality            AS modalidad,
    COUNT(f.secop_process_key)          AS num_procesos,
    SUM(f.awarded_value)                AS valor_total_adjudicado,
    ROUND(
        100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2
    )                                   AS pct_procesos
FROM dw.fact_secop_process f
JOIN dw.dim_contracting_modality dcm ON f.modality_key = dcm.modality_key
WHERE dcm.contracting_modality IS NOT NULL
GROUP BY dcm.contracting_modality
ORDER BY num_procesos DESC;


-- KPI-11: Top 10 entidades por valor adjudicado (SECOP II)
SELECT
    de.entity_name                          AS entidad,
    de.entity_department                    AS departamento,
    COUNT(f.secop_process_key)              AS num_procesos,
    SUM(f.awarded_value)                    AS valor_adjudicado_total,
    AVG(f.awarded_value)                    AS valor_adjudicado_promedio
FROM dw.fact_secop_process f
JOIN dw.dim_entity de ON f.entity_key = de.entity_key
WHERE f.awarded_value IS NOT NULL
  AND de.entity_name IS NOT NULL
GROUP BY de.entity_name, de.entity_department
ORDER BY valor_adjudicado_total DESC
LIMIT 10;


-- KPI-12: Distribución por tipo de contrato (SECOP II)
SELECT
    dct.contract_type                   AS tipo_contrato,
    COUNT(f.secop_process_key)          AS num_procesos,
    SUM(f.awarded_value)                AS valor_total
FROM dw.fact_secop_process f
JOIN dw.dim_contract_type dct ON f.contract_type_key = dct.contract_type_key
WHERE dct.contract_type IS NOT NULL
GROUP BY dct.contract_type
ORDER BY num_procesos DESC
LIMIT 10;


-- KPI-13: Tasa de adjudicación por modalidad (procesos con adjudicado=true)
SELECT
    dcm.contracting_modality                AS modalidad,
    COUNT(*)                                AS total_procesos,
    COUNT(CASE WHEN f.adjudicated = 'true' THEN 1 END) AS adjudicados,
    ROUND(
        100.0 * COUNT(CASE WHEN f.adjudicated = 'true' THEN 1 END)
        / NULLIF(COUNT(*), 0), 2
    )                                       AS tasa_adjudicacion_pct
FROM dw.fact_secop_process f
JOIN dw.dim_contracting_modality dcm ON f.modality_key = dcm.modality_key
WHERE dcm.contracting_modality IS NOT NULL
GROUP BY dcm.contracting_modality
ORDER BY total_procesos DESC;


-- =============================================================================
-- SECCIÓN 3: ANÁLISIS INTEGRADO (TVEC + SECOP II)
-- =============================================================================

-- KPI-14: Entidades presentes en AMBAS fuentes (cruce TVEC y SECOP II)
SELECT
    de.entity_name      AS entidad,
    de.entity_nit       AS nit,
    de.entity_sector    AS sector,
    de.entity_department AS departamento
FROM dw.dim_entity de
WHERE de.appears_in_tvec  = TRUE
  AND de.appears_in_secop = TRUE
ORDER BY de.entity_name;


-- KPI-15: Comparación gasto TVEC vs valor adjudicado SECOP por entidad
-- (entidades que aparecen en ambas fuentes)
WITH gasto_tvec AS (
    SELECT
        f.entity_key,
        SUM(f.order_value) AS gasto_tvec
    FROM dw.fact_purchase_order f
    WHERE f.order_value IS NOT NULL
    GROUP BY f.entity_key
),
valor_secop AS (
    SELECT
        f.entity_key,
        SUM(f.awarded_value) AS valor_secop
    FROM dw.fact_secop_process f
    WHERE f.awarded_value IS NOT NULL
    GROUP BY f.entity_key
)
SELECT
    de.entity_name              AS entidad,
    COALESCE(gt.gasto_tvec, 0)  AS gasto_tvec_cop,
    COALESCE(vs.valor_secop, 0) AS valor_secop_cop,
    COALESCE(gt.gasto_tvec, 0) + COALESCE(vs.valor_secop, 0) AS total_combinado
FROM dw.dim_entity de
JOIN gasto_tvec  gt ON de.entity_key = gt.entity_key
JOIN valor_secop vs ON de.entity_key = vs.entity_key
ORDER BY total_combinado DESC
LIMIT 15;


-- KPI-16: Proveedores comunes TVEC/SECOP II (posibles concentradores de contratos)
SELECT
    ds.supplier_name                    AS proveedor,
    ds.supplier_nit                     AS nit,
    ds.appears_in_tvec                  AS en_tvec,
    ds.appears_in_secop                 AS en_secop,
    COUNT(DISTINCT f1.purchase_order_key) AS ordenes_tvec,
    COUNT(DISTINCT f2.secop_process_key)  AS procesos_secop
FROM dw.dim_supplier ds
LEFT JOIN dw.fact_purchase_order  f1 ON ds.supplier_key = f1.supplier_key
LEFT JOIN dw.fact_secop_process   f2 ON ds.supplier_key = f2.supplier_key
WHERE ds.appears_in_tvec  = TRUE
  AND ds.appears_in_secop = TRUE
GROUP BY ds.supplier_name, ds.supplier_nit, ds.appears_in_tvec, ds.appears_in_secop
ORDER BY (COUNT(DISTINCT f1.purchase_order_key) + COUNT(DISTINCT f2.secop_process_key)) DESC
LIMIT 20;
