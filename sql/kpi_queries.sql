-- sql/02_kpi_queries.sql
-- KPIs (ODS16 - Compras Públicas TVEC)
-- Fuente: Data Warehouse (PostgreSQL) - dw_ODS16

-- KPI 1: Gasto total y número de órdenes por mes
SELECT
  t.anio,
  t.mes,
  COUNT(*) AS ordenes,
  SUM(f.total) AS gasto_total
FROM fact_orden_compra f
JOIN dim_tiempo t ON f.tiempo_key = t.tiempo_key
WHERE f.total IS NOT NULL
GROUP BY t.anio, t.mes
ORDER BY t.anio, t.mes;


-- KPI 2: Órdenes por estado (volumen)
SELECT
  e.estado,
  COUNT(*) AS ordenes
FROM fact_orden_compra f
JOIN dim_estado e ON f.estado_key = e.estado_key
GROUP BY e.estado
ORDER BY ordenes DESC;


-- KPI 3: Top 10 entidades por gasto (y ticket promedio)
SELECT
  en.entidad,
  COUNT(*) AS ordenes,
  SUM(f.total) AS gasto_total,
  AVG(f.total) AS ticket_promedio
FROM fact_orden_compra f
JOIN dim_entidad en ON f.entidad_key = en.entidad_key
WHERE f.total IS NOT NULL
GROUP BY en.entidad
ORDER BY gasto_total DESC
LIMIT 10;


-- KPI 4: Top 10 proveedores por gasto (y ticket promedio)
SELECT
  p.proveedor,
  COUNT(*) AS ordenes,
  SUM(f.total) AS gasto_total,
  AVG(f.total) AS ticket_promedio
FROM fact_orden_compra f
JOIN dim_proveedor p ON f.proveedor_key = p.proveedor_key
WHERE f.total IS NOT NULL
GROUP BY p.proveedor
ORDER BY gasto_total DESC
LIMIT 10;


-- KPI 5: Días promedio hasta vencimiento por estado (eficiencia/condiciones)
SELECT
  s.estado,
  COUNT(*) AS ordenes_con_vencimiento,
  AVG((f.fecha_vence - t.fecha)) AS dias_promedio_vencimiento
FROM fact_orden_compra f
JOIN dim_estado s ON f.estado_key = s.estado_key
JOIN dim_tiempo t ON f.tiempo_key = t.tiempo_key
WHERE f.fecha_vence IS NOT NULL
GROUP BY s.estado
ORDER BY dias_promedio_vencimiento DESC;


-- KPI 6: Concentración de gasto: % del gasto total en Top 10 Entidades
WITH tot AS (
  SELECT SUM(total) AS total_gasto
  FROM fact_orden_compra
  WHERE total IS NOT NULL
),
top10 AS (
  SELECT SUM(x.total) AS gasto_top10
  FROM (
    SELECT entidad_key, SUM(total) AS total
    FROM fact_orden_compra
    WHERE total IS NOT NULL
    GROUP BY entidad_key
    ORDER BY total DESC
    LIMIT 10
  ) x
)
SELECT
  top10.gasto_top10,
  tot.total_gasto,
  100.0 * top10.gasto_top10 / tot.total_gasto AS pct_gasto_top10_entidades
FROM top10, tot;


-- KPI 7: Concentración de gasto: % del gasto total en Top 10 Proveedores
WITH tot AS (
  SELECT SUM(total) AS total_gasto
  FROM fact_orden_compra
  WHERE total IS NOT NULL
),
top10 AS (
  SELECT SUM(x.total) AS gasto_top10
  FROM (
    SELECT proveedor_key, SUM(total) AS total
    FROM fact_orden_compra
    WHERE total IS NOT NULL
    GROUP BY proveedor_key
    ORDER BY total DESC
    LIMIT 10
  ) x
)
SELECT
  top10.gasto_top10,
  tot.total_gasto,
  100.0 * top10.gasto_top10 / tot.total_gasto AS pct_gasto_top10_proveedores
FROM top10, tot;


-- KPI 8: Ticket promedio vs mediana por año (precio “típico”)
SELECT
  t.anio,
  AVG(f.total) AS ticket_promedio,
  percentile_cont(0.50) WITHIN GROUP (ORDER BY f.total) AS ticket_mediana
FROM fact_orden_compra f
JOIN dim_tiempo t ON f.tiempo_key = t.tiempo_key
WHERE f.total IS NOT NULL
GROUP BY t.anio
ORDER BY t.anio;


-- KPI 9: Señal de fraccionamiento (entidad-proveedor con muchas órdenes pequeñas)
SELECT
  e.entidad,
  p.proveedor,
  COUNT(*) AS num_ordenes,
  AVG(f.total) AS ticket_promedio,
  SUM(f.total) AS gasto_total
FROM fact_orden_compra f
JOIN dim_entidad e ON f.entidad_key = e.entidad_key
JOIN dim_proveedor p ON f.proveedor_key = p.proveedor_key
WHERE f.total IS NOT NULL
GROUP BY e.entidad, p.proveedor
HAVING COUNT(*) >= 30 AND AVG(f.total) <= 5000000
ORDER BY num_ordenes DESC, gasto_total DESC
LIMIT 20;