-- =============================================================================
-- sql/create_dw_schema_v2.sql
-- Data Warehouse — Modelo Dimensional Corte 2
-- ETL ODS16 | TVEC + SECOP II | Universidad Autónoma de Occidente
--
-- Ejecutar sobre la base de datos: etl_dw
--   psql -U postgres -d etl_dw -f sql/create_dw_schema_v2.sql
--
-- Esquema: dw
-- Tablas: 8 dimensiones + 2 facts (star schema)
-- =============================================================================

-- Crear el esquema si no existe
CREATE SCHEMA IF NOT EXISTS dw;


-- =============================================================================
-- LIMPIEZA (DROP en orden correcto: primero facts, luego dims)
-- =============================================================================

DROP TABLE IF EXISTS dw.fact_purchase_order      CASCADE;
DROP TABLE IF EXISTS dw.fact_secop_process       CASCADE;

DROP TABLE IF EXISTS dw.dim_time                 CASCADE;
DROP TABLE IF EXISTS dw.dim_entity               CASCADE;
DROP TABLE IF EXISTS dw.dim_supplier             CASCADE;
DROP TABLE IF EXISTS dw.dim_status               CASCADE;
DROP TABLE IF EXISTS dw.dim_aggregation          CASCADE;
DROP TABLE IF EXISTS dw.dim_location             CASCADE;
DROP TABLE IF EXISTS dw.dim_contracting_modality CASCADE;
DROP TABLE IF EXISTS dw.dim_contract_type        CASCADE;


-- =============================================================================
-- DIMENSIONES CONFORMADAS
-- =============================================================================

-- Dimensión Tiempo — cubre todas las fechas de TVEC y SECOP II
-- Grain: un día calendario por fila
CREATE TABLE dw.dim_time (
    date_key        INT          NOT NULL,   -- YYYYMMDD, clave natural
    date            DATE         NOT NULL UNIQUE,
    year            SMALLINT,
    quarter         SMALLINT,
    month           SMALLINT,
    month_name      VARCHAR(20),
    day             SMALLINT,
    day_of_week     SMALLINT,    -- 1=lunes ... 7=domingo (ISO)
    CONSTRAINT pk_dim_time PRIMARY KEY (date_key)
);


-- Dimensión Entidad — entidades públicas presentes en TVEC y/o SECOP II
-- Clave de negocio: entity_match_key (NIT estandarizado)
CREATE TABLE dw.dim_entity (
    entity_key          SERIAL  NOT NULL,
    entity_match_key    TEXT    NOT NULL UNIQUE,  -- clave de negocio
    entity_nit          TEXT,
    entity_name         TEXT,
    entity_id           TEXT,
    entity_sector       TEXT,
    entity_branch       TEXT,
    entity_order        TEXT,
    entity_department   TEXT,
    entity_city         TEXT,
    appears_in_tvec     BOOLEAN DEFAULT FALSE,
    appears_in_secop    BOOLEAN DEFAULT FALSE,
    CONSTRAINT pk_dim_entity PRIMARY KEY (entity_key)
);


-- Dimensión Proveedor — proveedores de bienes/servicios en TVEC y/o SECOP II
-- Clave de negocio: supplier_match_key (NIT estandarizado)
CREATE TABLE dw.dim_supplier (
    supplier_key                SERIAL  NOT NULL,
    supplier_match_key          TEXT    NOT NULL UNIQUE,
    supplier_nit                TEXT,
    supplier_name               TEXT,
    supplier_code               TEXT,
    supplier_economic_activity  TEXT,
    supplier_department         TEXT,
    supplier_city               TEXT,
    appears_in_tvec             BOOLEAN DEFAULT FALSE,
    appears_in_secop            BOOLEAN DEFAULT FALSE,
    CONSTRAINT pk_dim_supplier PRIMARY KEY (supplier_key)
);


-- Dimensión Estado — estados de órdenes (TVEC) y procesos (SECOP II)
-- Incluye la fuente de origen para distinguir valores homónimos
CREATE TABLE dw.dim_status (
    status_key      SERIAL      NOT NULL,
    status_name     TEXT        NOT NULL,
    status_source   VARCHAR(20) NOT NULL,   -- 'TVEC' | 'SECOP II'
    CONSTRAINT pk_dim_status PRIMARY KEY (status_key),
    CONSTRAINT uq_dim_status UNIQUE (status_name, status_source)
);


-- Dimensión Agregación — tipo de agregación de la orden (solo TVEC)
-- Ej: 'Grandes Superficies', 'Acuerdo Marco', etc.
CREATE TABLE dw.dim_aggregation (
    aggregation_key     SERIAL  NOT NULL,
    aggregation_name    TEXT    NOT NULL UNIQUE,
    CONSTRAINT pk_dim_aggregation PRIMARY KEY (aggregation_key)
);


-- Dimensión Ubicación — ciudades y departamentos de Colombia
-- Aplica a órdenes TVEC y a entidad/proveedor en SECOP II
CREATE TABLE dw.dim_location (
    location_key    SERIAL      NOT NULL,
    city            TEXT,
    department      TEXT,
    source          VARCHAR(30),   -- 'TVEC' | 'SECOP_ENTITY' | 'SECOP_SUPPLIER'
    CONSTRAINT pk_dim_location PRIMARY KEY (location_key)
);


-- Dimensión Modalidad de Contratación — exclusiva de SECOP II
-- Ej: 'Licitación Pública', 'Contratación Directa', etc.
CREATE TABLE dw.dim_contracting_modality (
    modality_key            SERIAL  NOT NULL,
    contracting_modality    TEXT    NOT NULL,
    modality_justification  TEXT,
    CONSTRAINT pk_dim_contracting_modality PRIMARY KEY (modality_key)
);


-- Dimensión Tipo de Contrato — exclusiva de SECOP II
-- Ej: 'Contrato de Prestación de Servicios', 'Suministro', etc.
CREATE TABLE dw.dim_contract_type (
    contract_type_key   SERIAL  NOT NULL,
    contract_type       TEXT    NOT NULL,
    contract_subtype    TEXT,
    CONSTRAINT pk_dim_contract_type PRIMARY KEY (contract_type_key)
);


-- =============================================================================
-- TABLAS DE HECHOS
-- =============================================================================

-- Fact Orden de Compra (TVEC)
-- Grain: una orden de compra de la Tienda Virtual del Estado Colombiano
-- ~160 783 filas | Fuente: tienda_estado_colombiano.csv
CREATE TABLE dw.fact_purchase_order (
    purchase_order_key  TEXT    NOT NULL,   -- clave de negocio TVEC

    order_id            TEXT,
    order_reference     TEXT,

    -- claves foráneas a dimensiones
    order_date_key          INT     REFERENCES dw.dim_time(date_key),
    expiration_date_key     INT     REFERENCES dw.dim_time(date_key),
    entity_key              INT     REFERENCES dw.dim_entity(entity_key),
    supplier_key            INT     REFERENCES dw.dim_supplier(supplier_key),
    status_key              INT     REFERENCES dw.dim_status(status_key),
    aggregation_key         INT     REFERENCES dw.dim_aggregation(aggregation_key),
    location_key            INT     REFERENCES dw.dim_location(location_key),

    -- atributos degenerados de fecha (filtrado rápido sin JOIN a dim_time)
    order_year      SMALLINT,
    order_month     SMALLINT,
    order_day       SMALLINT,

    -- medidas
    order_value     NUMERIC(22, 2),

    -- banderas de clasificación
    post_conflict       TEXT,
    obligated_entity    TEXT,

    CONSTRAINT pk_fact_purchase_order PRIMARY KEY (purchase_order_key)
);


-- Fact Proceso SECOP II
-- Grain: un proceso de contratación publicado en SECOP II
-- ~50 000 filas | Fuente: API datos.gov.co/resource/p6dx-8zbt.json
CREATE TABLE dw.fact_secop_process (
    secop_process_key   TEXT    NOT NULL,   -- clave de negocio SECOP

    process_id          TEXT,
    process_reference   TEXT,

    -- claves foráneas a dimensiones
    publication_date_key    INT     REFERENCES dw.dim_time(date_key),
    award_date_key          INT     REFERENCES dw.dim_time(date_key),
    entity_key              INT     REFERENCES dw.dim_entity(entity_key),
    supplier_key            INT     REFERENCES dw.dim_supplier(supplier_key),
    status_key              INT     REFERENCES dw.dim_status(status_key),
    entity_location_key     INT     REFERENCES dw.dim_location(location_key),
    supplier_location_key   INT     REFERENCES dw.dim_location(location_key),
    modality_key            INT     REFERENCES dw.dim_contracting_modality(modality_key),
    contract_type_key       INT     REFERENCES dw.dim_contract_type(contract_type_key),

    -- atributos degenerados de fecha
    publication_year    SMALLINT,
    publication_month   SMALLINT,
    publication_day     SMALLINT,

    -- medidas
    base_price      NUMERIC(22, 2),
    awarded_value   NUMERIC(22, 2),

    -- otros atributos del proceso
    adjudicated TEXT,
    award_id    TEXT,
    category_code   TEXT,
    process_url TEXT,

    CONSTRAINT pk_fact_secop_process PRIMARY KEY (secop_process_key)
);


-- =============================================================================
-- ÍNDICES DE RENDIMIENTO
-- =============================================================================

-- Fact órdenes TVEC
CREATE INDEX IF NOT EXISTS idx_fpo_entity        ON dw.fact_purchase_order(entity_key);
CREATE INDEX IF NOT EXISTS idx_fpo_supplier      ON dw.fact_purchase_order(supplier_key);
CREATE INDEX IF NOT EXISTS idx_fpo_status        ON dw.fact_purchase_order(status_key);
CREATE INDEX IF NOT EXISTS idx_fpo_aggregation   ON dw.fact_purchase_order(aggregation_key);
CREATE INDEX IF NOT EXISTS idx_fpo_location      ON dw.fact_purchase_order(location_key);
CREATE INDEX IF NOT EXISTS idx_fpo_order_date    ON dw.fact_purchase_order(order_date_key);
CREATE INDEX IF NOT EXISTS idx_fpo_year          ON dw.fact_purchase_order(order_year);
CREATE INDEX IF NOT EXISTS idx_fpo_value         ON dw.fact_purchase_order(order_value);

-- Fact procesos SECOP II
CREATE INDEX IF NOT EXISTS idx_fsp_entity        ON dw.fact_secop_process(entity_key);
CREATE INDEX IF NOT EXISTS idx_fsp_supplier      ON dw.fact_secop_process(supplier_key);
CREATE INDEX IF NOT EXISTS idx_fsp_modality      ON dw.fact_secop_process(modality_key);
CREATE INDEX IF NOT EXISTS idx_fsp_contract_type ON dw.fact_secop_process(contract_type_key);
CREATE INDEX IF NOT EXISTS idx_fsp_pub_date      ON dw.fact_secop_process(publication_date_key);
CREATE INDEX IF NOT EXISTS idx_fsp_pub_year      ON dw.fact_secop_process(publication_year);
CREATE INDEX IF NOT EXISTS idx_fsp_awarded       ON dw.fact_secop_process(awarded_value);

-- Dimensiones — búsquedas frecuentes por nombre y NIT
CREATE INDEX IF NOT EXISTS idx_entity_nit        ON dw.dim_entity(entity_nit);
CREATE INDEX IF NOT EXISTS idx_entity_name       ON dw.dim_entity(entity_name);
CREATE INDEX IF NOT EXISTS idx_supplier_nit      ON dw.dim_supplier(supplier_nit);
CREATE INDEX IF NOT EXISTS idx_supplier_name     ON dw.dim_supplier(supplier_name);
