"""DDL of the gold layer (star schema). Every statement is idempotent (IF NOT EXISTS).

Changes from the Project 1 model:

* dim_period is replaced by dim_date, at the grain of the day;
* dim_area is dropped (no longer used);
* the Vélo'v measures move to their own fact table, fact_segment_velov, which has
  no infrastructure dimension.

PostGIS is not installed in the container: geometries are stored as WKT text (EPSG:4326).
"""

from __future__ import annotations

import logging

from psycopg2 import sql

from bikeability.warehouse.db import WarehouseSettings, connect, ensure_database

log = logging.getLogger(__name__)

TABLES = ("dim_date", "dim_infrastructure", "dim_segment", "fact_segment_bikeability", "fact_segment_velov")

DDL = """
CREATE TABLE IF NOT EXISTS dim_date (
    date_key            integer     PRIMARY KEY,            -- YYYYMMDD
    full_date           date        NOT NULL UNIQUE,
    year                smallint    NOT NULL,
    quarter             smallint    NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month               smallint    NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name          text        NOT NULL,
    day_of_month        smallint    NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    iso_week            smallint    NOT NULL,
    day_of_week         smallint    NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),  -- 1 = Monday
    day_name            text        NOT NULL,
    is_weekend          boolean     NOT NULL,
    is_public_holiday   boolean     NOT NULL,
    holiday_name        text
);

CREATE TABLE IF NOT EXISTS dim_infrastructure (
    infra_key           smallint    PRIMARY KEY,
    infra_code          text        NOT NULL UNIQUE,
    label_fr            text        NOT NULL,
    label_en            text        NOT NULL,
    is_separated        boolean,
    protection_score    numeric(3,2) CHECK (protection_score BETWEEN 0 AND 1),
    osm_rule            text,
    grandlyon_values    text[]
);

CREATE TABLE IF NOT EXISTS dim_segment (
    segment_key         bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    osm_way_id          bigint      NOT NULL,
    street_name         text,
    highway_class       text        NOT NULL,
    ref                 text,
    surface             text,
    maxspeed            smallint,                           -- km/h
    lit                 boolean,
    oneway              boolean,
    cycleway            text,
    bicycle             text,
    osm_infra_code      text,
    length_m            numeric(8,1) NOT NULL CHECK (length_m >= 0),
    geom_wkt            text        NOT NULL,               -- LINESTRING, EPSG:4326
    osm_snapshot        date        NOT NULL,
    row_hash            text        NOT NULL,
    valid_from          date        NOT NULL,
    valid_to            date        NOT NULL DEFAULT DATE '9999-12-31',
    is_current          boolean     NOT NULL DEFAULT true,
    CHECK (valid_from <= valid_to)
);
CREATE UNIQUE INDEX IF NOT EXISTS dim_segment_current_way_uq ON dim_segment (osm_way_id) WHERE is_current;
CREATE INDEX IF NOT EXISTS dim_segment_way_validity_idx ON dim_segment (osm_way_id, valid_from, valid_to);
CREATE INDEX IF NOT EXISTS dim_segment_street_name_idx ON dim_segment (street_name);

CREATE TABLE IF NOT EXISTS fact_segment_bikeability (
    date_key            integer     NOT NULL REFERENCES dim_date (date_key),
    segment_key         bigint      NOT NULL REFERENCES dim_segment (segment_key),
    infra_key           smallint    NOT NULL REFERENCES dim_infrastructure (infra_key),
    crash_count         integer     CHECK (crash_count >= 0),
    crash_severe_count  integer     CHECK (crash_severe_count >= 0 AND crash_severe_count <= crash_count),
    crash_rate_per_km   numeric(10,3),
    avg_gradient_pct    numeric(5,2),
    max_gradient_pct    numeric(5,2),
    car_daily_flow      integer,
    bike_parking_spaces integer,
    pump_count          integer,
    sources_agree       boolean,
    s_infra             numeric(5,4),
    s_safety            numeric(5,4),
    s_traffic           numeric(5,4),
    s_slope             numeric(5,4),
    s_services          numeric(5,4),
    bikeability_index   numeric(5,2) CHECK (bikeability_index BETWEEN 0 AND 100),
    loaded_at           timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (date_key, segment_key, infra_key)
);
CREATE INDEX IF NOT EXISTS fact_bikeability_segment_idx ON fact_segment_bikeability (segment_key);
CREATE INDEX IF NOT EXISTS fact_bikeability_infra_idx ON fact_segment_bikeability (infra_key);

CREATE TABLE IF NOT EXISTS fact_segment_velov (
    date_key              integer   NOT NULL REFERENCES dim_date (date_key),
    segment_key           bigint    NOT NULL REFERENCES dim_segment (segment_key),
    velov_station_count   integer   CHECK (velov_station_count >= 0),
    avg_bikes             numeric(6,2),
    avg_docks             numeric(6,2),
    avg_daily_departures  numeric(8,2),
    loaded_at             timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (date_key, segment_key)
);
CREATE INDEX IF NOT EXISTS fact_velov_segment_idx ON fact_segment_velov (segment_key);
"""

COMMENTS = {
    "dim_date": "Calendar, one row per day (date_key = YYYYMMDD), French public holidays.",
    "dim_infrastructure": "Cycling infrastructure vocabulary (infra_code), static.",
    "dim_segment": "OSM street segments (one OSM way) of the Métropole de Lyon, SCD type 2: a new version "
                   "when a tracked attribute changes in a newer OSM extract; geometry/length overwritten (type 1).",
    "fact_segment_bikeability": "Grain: one segment x one day x one infrastructure. Crash measures from BAAC "
                                "(crash_rate_per_km is not additive: recompute it from sums), other measures "
                                "and index components from the other sources.",
    "fact_segment_velov": "Grain: one segment x one day. Vélo'v measures (no infrastructure dimension).",
}


def create_schema(settings: WarehouseSettings, recreate: bool = False) -> dict:
    """Create the database, the schema and the tables (drop them first if `recreate`)."""
    created_db = ensure_database(settings)
    schema = sql.Identifier(settings.schema)
    with connect(settings) as conn, conn.cursor() as cur:
        if recreate:
            log.warning("Dropping schema %s and all its tables", settings.schema)
            cur.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(schema))
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(schema))
        cur.execute(sql.SQL("SET search_path TO {}, public").format(schema))
        cur.execute(DDL)
        for table, comment in COMMENTS.items():
            cur.execute(sql.SQL("COMMENT ON TABLE {} IS %s").format(sql.Identifier(table)), (comment,))
        cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = %s ORDER BY 1",
                    (settings.schema,))
        tables = [row[0] for row in cur.fetchall()]
    log.info("Schema %s ready: %s", settings.schema, tables)
    return {"database": settings.dbname, "database_created": created_db, "schema": settings.schema,
            "tables": tables, "recreated": recreate}
