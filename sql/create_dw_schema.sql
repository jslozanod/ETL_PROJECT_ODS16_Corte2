-- sql/01_create_dw_schema.sql
-- Proyecto ODS16 - TVEC (DW Star Schema)
-- Ejecutar en la BD: dw_ODS16

-- 1) Drop en orden (primero fact, luego dims)
DROP TABLE IF EXISTS fact_orden_compra CASCADE;

DROP TABLE IF EXISTS dim_tiempo CASCADE;
DROP TABLE IF EXISTS dim_entidad CASCADE;
DROP TABLE IF EXISTS dim_proveedor CASCADE;
DROP TABLE IF EXISTS dim_estado CASCADE;
DROP TABLE IF EXISTS dim_agregacion CASCADE;

-- 2) Dimensiones
CREATE TABLE dim_tiempo (
  tiempo_key SERIAL PRIMARY KEY,
  fecha DATE NOT NULL UNIQUE,
  anio INT,
  mes INT,
  dia INT,
  trimestre INT
);

CREATE TABLE dim_entidad (
  entidad_key SERIAL PRIMARY KEY,
  rama_de_la_entidad TEXT,
  orden_de_la_entidad TEXT,
  sector_de_la_entidad TEXT,
  entidad TEXT,
  solicitante TEXT,
  CONSTRAINT uq_dim_entidad UNIQUE
  (rama_de_la_entidad, orden_de_la_entidad, sector_de_la_entidad, entidad, solicitante)
);

CREATE TABLE dim_proveedor (
  proveedor_key SERIAL PRIMARY KEY,
  proveedor TEXT NOT NULL UNIQUE
);

CREATE TABLE dim_estado (
  estado_key SERIAL PRIMARY KEY,
  estado TEXT NOT NULL UNIQUE
);

CREATE TABLE dim_agregacion (
  agregacion_key SERIAL PRIMARY KEY,
  agregacion TEXT NOT NULL UNIQUE
);

-- 3) Hechos
CREATE TABLE fact_orden_compra (
  fact_id BIGSERIAL PRIMARY KEY,
  identificador_de_la_orden TEXT NOT NULL UNIQUE,

  tiempo_key INT NOT NULL REFERENCES dim_tiempo(tiempo_key),
  entidad_key INT NOT NULL REFERENCES dim_entidad(entidad_key),
  proveedor_key INT NOT NULL REFERENCES dim_proveedor(proveedor_key),
  estado_key INT NOT NULL REFERENCES dim_estado(estado_key),
  agregacion_key INT NOT NULL REFERENCES dim_agregacion(agregacion_key),

  solicitud BIGINT,
  fecha_vence DATE,
  items TEXT,
  total NUMERIC(18,2)
);

-- 4) Índices útiles (rendimiento en queries)
CREATE INDEX IF NOT EXISTS idx_fact_tiempo ON fact_orden_compra(tiempo_key);
CREATE INDEX IF NOT EXISTS idx_fact_entidad ON fact_orden_compra(entidad_key);
CREATE INDEX IF NOT EXISTS idx_fact_proveedor ON fact_orden_compra(proveedor_key);
CREATE INDEX IF NOT EXISTS idx_fact_estado ON fact_orden_compra(estado_key);
CREATE INDEX IF NOT EXISTS idx_fact_agregacion ON fact_orden_compra(agregacion_key);
CREATE INDEX IF NOT EXISTS idx_fact_total ON fact_orden_compra(total);