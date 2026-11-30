-- =====================================================================
-- Cyclability Index of Lyon — Production zone (star schema)
-- Target: PostgreSQL 16 + PostGIS 3.4   |   CRS: Lambert-93 (EPSG:2154)
-- Grain of the fact table: one OSM road segment (way) x one analysis period
-- =====================================================================

CREATE EXTENSION IF NOT EXISTS postgis;
CREATE SCHEMA IF NOT EXISTS prod;
SET search_path = prod, public;

-- ---------------------------------------------------------------------
-- dim_period  (Static) — the window over which measures are computed
-- One row per published build of the index. Rows are never updated.
-- ---------------------------------------------------------------------
CREATE TABLE dim_period (
    period_key      SMALLINT     PRIMARY KEY,
    label           VARCHAR(40)  NOT NULL UNIQUE,          -- e.g. '2026-11 build'
    crash_from      DATE         NOT NULL,                 -- BAAC window start (2019-01-01)
    crash_to        DATE         NOT NULL,                 -- BAAC window end   (2024-12-31)
    velov_from      DATE         NOT NULL,                 -- Vélo'v collection window start
    velov_to        DATE         NOT NULL,                 -- Vélo'v collection window end
    osm_snapshot    DATE         NOT NULL,                 -- date of the OSM extract used
    built_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CHECK (crash_from <= crash_to AND velov_from <= velov_to)
);

-- ---------------------------------------------------------------------
-- dim_infrastructure  (Static) — harmonised cycle-infrastructure taxonomy
-- Maps OSM tags and Grand Lyon "type_amenagement" onto one vocabulary.
-- ---------------------------------------------------------------------
CREATE TABLE dim_infrastructure (
    infra_key         SMALLINT      PRIMARY KEY,
    infra_code        VARCHAR(20)   NOT NULL UNIQUE,       -- 'TRACK', 'LANE', ...
    label_en          VARCHAR(60)   NOT NULL,
    label_fr          VARCHAR(60)   NOT NULL,
    is_separated      BOOLEAN       NOT NULL,              -- physically separated from cars
    protection_score  NUMERIC(3,2)  NOT NULL CHECK (protection_score BETWEEN 0 AND 1),
    osm_rule          TEXT          NOT NULL,              -- OSM tag rule that maps here
    grandlyon_values  TEXT                                 -- Grand Lyon values that map here
);

-- ---------------------------------------------------------------------
-- dim_area  (SCD Type 1) — commune / Lyon arrondissement
-- Name or boundary corrections overwrite; history is not analytically useful.
-- ---------------------------------------------------------------------
CREATE TABLE dim_area (
    area_key        SMALLINT     PRIMARY KEY,
    insee_code      CHAR(5)      NOT NULL UNIQUE,          -- 69381..69389 for Lyon 1er..9e
    area_name       VARCHAR(80)  NOT NULL,
    area_type       VARCHAR(15)  NOT NULL CHECK (area_type IN ('arrondissement','commune')),
    geom            geometry(MultiPolygon, 2154),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------
-- dim_segment  (SCD Type 2) — OSM way with its physical attributes
-- A new version is created when a tracked attribute changes
-- (cycleway, maxspeed, surface, highway class, name) so that index values
-- of past periods stay tied to the street as it was at that time.
-- ---------------------------------------------------------------------
CREATE TABLE dim_segment (
    segment_key      BIGSERIAL     PRIMARY KEY,            -- surrogate key
    osm_way_id       BIGINT        NOT NULL,               -- natural key
    street_name      VARCHAR(120),                         -- OSM name=* (nullable)
    highway_class    VARCHAR(30)   NOT NULL,               -- OSM highway=*
    surface          VARCHAR(30),                          -- OSM surface=*
    maxspeed_kmh     SMALLINT,
    is_lit           BOOLEAN,
    is_oneway        BOOLEAN       NOT NULL DEFAULT FALSE,
    bike_contraflow  BOOLEAN       NOT NULL DEFAULT FALSE, -- oneway:bicycle=no
    length_m         NUMERIC(8,1)  NOT NULL CHECK (length_m > 0),
    geom             geometry(LineString, 2154) NOT NULL,
    attr_hash        CHAR(32)      NOT NULL,               -- md5 of tracked attributes
    valid_from       DATE          NOT NULL,
    valid_to         DATE          NOT NULL DEFAULT DATE '9999-12-31',
    is_current       BOOLEAN       NOT NULL DEFAULT TRUE,
    UNIQUE (osm_way_id, valid_from)
);
CREATE UNIQUE INDEX ux_segment_current ON dim_segment (osm_way_id) WHERE is_current;
CREATE INDEX ix_segment_geom ON dim_segment USING gist (geom);

-- ---------------------------------------------------------------------
-- fact_segment_bikeability — one row per segment version per period
-- Raw measures + normalised component scores (0–1) + composite index.
-- ---------------------------------------------------------------------
CREATE TABLE fact_segment_bikeability (
    period_key             SMALLINT   NOT NULL REFERENCES dim_period,
    segment_key            BIGINT     NOT NULL REFERENCES dim_segment,
    area_key               SMALLINT   NOT NULL REFERENCES dim_area,
    infra_key              SMALLINT   NOT NULL REFERENCES dim_infrastructure,
    -- safety (BAAC, crashes snapped within 25 m)
    crash_count            SMALLINT     NOT NULL DEFAULT 0,
    crash_severe_count     SMALLINT     NOT NULL DEFAULT 0,  -- killed or hospitalised cyclist
    crash_rate_per_km      NUMERIC(7,2) NOT NULL DEFAULT 0,  -- severity-weighted crashes / km
    -- terrain (Grand Lyon MNT 2023, sampled every 5 m)
    avg_gradient_pct       NUMERIC(4,1),
    max_gradient_pct       NUMERIC(4,1),
    -- motor traffic (Criter sensor matched to segment, nullable)
    car_daily_flow         INTEGER,
    -- Vélo'v (stations within 300 m)
    velov_station_count    SMALLINT     NOT NULL DEFAULT 0,
    avg_bikes_available    NUMERIC(5,1),
    avg_docks_available    NUMERIC(5,1),
    avg_daily_departures   NUMERIC(6,1),                     -- estimated turnover
    -- services (parking within 150 m, pumps within 300 m)
    bike_parking_spaces    SMALLINT     NOT NULL DEFAULT 0,
    pump_count             SMALLINT     NOT NULL DEFAULT 0,
    -- data quality
    sources_agree          BOOLEAN,                          -- OSM vs Grand Lyon infra type
    -- normalised components (0 = worst, 1 = best)
    s_infra                NUMERIC(4,3) NOT NULL,
    s_safety               NUMERIC(4,3) NOT NULL,
    s_traffic              NUMERIC(4,3) NOT NULL,
    s_slope                NUMERIC(4,3) NOT NULL,
    s_services             NUMERIC(4,3) NOT NULL,
    bikeability_index      NUMERIC(5,1) NOT NULL CHECK (bikeability_index BETWEEN 0 AND 100),
    PRIMARY KEY (period_key, segment_key)
);
CREATE INDEX ix_fact_area  ON fact_segment_bikeability (area_key);
CREATE INDEX ix_fact_infra ON fact_segment_bikeability (infra_key);

-- ---------------------------------------------------------------------
-- Data-quality side table (not part of the star): crashes that could not
-- be attached to a segment. Used for the "crash match rate" check.
-- ---------------------------------------------------------------------
CREATE TABLE dq_crash_reject (
    period_key      SMALLINT     NOT NULL REFERENCES dim_period,
    num_acc         VARCHAR(12)  NOT NULL,                  -- BAAC accident id
    reason          VARCHAR(30)  NOT NULL,                  -- 'no_segment_25m', 'null_coords', 'commune_only', 'outside_metropole'
    lat             NUMERIC(9,6),
    lon             NUMERIC(9,6),
    PRIMARY KEY (period_key, num_acc)
);
