# Bronze layer: the staged files of each source copied into PostgreSQL (schema "bronze"),
# at their own grain, without business rules. dbt builds silver and gold from these tables.
# Every loader replaces the slice it owns (one OSM snapshot, one BAAC year, the Vélo'v days
# present in the staging file...), so it can be re-run without creating duplicates.

from __future__ import annotations

import dataclasses
import json
import logging

import geopandas as gpd
import pandas as pd
import shapely

from bikeability import osm_reference
from bikeability.baac import files
from bikeability.baac.export import ROOT_KEY
from bikeability.config import LAMBERT93, WGS84, Settings
from bikeability.infrastructure import UNKNOWN, infra_from_osm_tags, parse_maxspeed
from bikeability.io_utils import read_parquet
from bikeability.street_names import normalise
from bikeability.velov import stats as velov_stats
from bikeability.warehouse.db import WarehouseSettings, connect, copy_dataframe, ensure_database

log = logging.getLogger(__name__)

SCHEMA = "bronze"
TABLES = ("osm_segments", "baac_crashes", "velov_status_readings", "velov_station_days",
          "velov_station_segments", "grandlyon_segment_lanes")

DDL = """
CREATE TABLE IF NOT EXISTS osm_segments (
    osm_snapshot    date        NOT NULL,
    osm_way_id      bigint      NOT NULL,
    street_name     text,
    highway_class   text        NOT NULL,
    ref             text,
    surface         text,
    maxspeed        smallint,
    lit             boolean,
    oneway          boolean,
    cycleway        text,
    bicycle         text,
    osm_infra_code  text,
    length_m        numeric(8,1) NOT NULL,
    geom_wkt        text        NOT NULL,
    loaded_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (osm_snapshot, osm_way_id)
);
CREATE TABLE IF NOT EXISTS baac_crashes (
    num_acc         text        PRIMARY KEY,
    crash_year      smallint    NOT NULL,
    crash_date      date        NOT NULL,
    road_name       text,
    infra_code      text        NOT NULL,
    is_severe       boolean,
    lat             double precision,
    lon             double precision,
    osm_way_id      bigint,
    distance_m      numeric(8,1),
    loaded_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS baac_crashes_year_idx ON baac_crashes (crash_year);
CREATE TABLE IF NOT EXISTS velov_status_readings (
    station_id      text        NOT NULL,
    polled_at       timestamptz NOT NULL,
    last_reported   timestamptz,
    bikes           integer     NOT NULL,
    docks           integer     NOT NULL,
    is_renting      boolean,
    is_returning    boolean,
    loaded_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (station_id, polled_at)
);
CREATE INDEX IF NOT EXISTS velov_status_readings_polled_idx ON velov_status_readings (polled_at);
CREATE TABLE IF NOT EXISTS velov_station_days (
    station_id      text        NOT NULL,
    day             date        NOT NULL,
    n_polls         integer,
    avg_bikes       double precision,
    avg_docks       double precision,
    daily_departures double precision,
    pct_time_empty  double precision,
    pct_time_full   double precision,
    loaded_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (station_id, day)
);
CREATE TABLE IF NOT EXISTS velov_station_segments (
    osm_way_id      bigint      NOT NULL,
    station_id      text        NOT NULL,
    loaded_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (osm_way_id, station_id)
);
CREATE TABLE IF NOT EXISTS grandlyon_segment_lanes (
    osm_way_id      bigint      PRIMARY KEY,
    gl_infra_code   text,
    gl_coverage     double precision,
    gl_calm_zone    boolean,
    osm_infra_code  text,
    sources_agree   boolean,
    loaded_at       timestamptz NOT NULL DEFAULT now()
);
"""

# OSM tags kept as columns of a segment, and how the raw tag values are read.
CYCLEWAY_TAGS = {"cycleway": "cycleway", "cycleway_both": "cycleway:both",
                 "cycleway_left": "cycleway:left", "cycleway_right": "cycleway:right"}
ONEWAY_TRUE = {"yes", "1", "-1", "true"}
ONEWAY_FALSE = {"no", "0", "false"}
ROUNDABOUTS = {"roundabout", "circular"}
SEGMENT_COLUMNS = ["osm_way_id", "street_name", "highway_class", "ref", "surface", "maxspeed", "lit", "oneway",
                   "cycleway", "bicycle", "osm_infra_code", "length_m", "geom_wkt"]
# A crash farther than this from every segment of its street is reported (data problem).
MAX_EXPECTED_DISTANCE_M = 500.0


class BronzeLoadError(RuntimeError):
    pass


def _bronze(dwh: WarehouseSettings) -> WarehouseSettings:
    return dataclasses.replace(dwh, schema=SCHEMA)


def create_schema(dwh: WarehouseSettings, recreate: bool = False) -> dict:
    """Create the database and the bronze tables. `recreate` drops every layer first
    (bronze, silver, snapshots, gold): dbt rebuilds the last three."""
    created_db = ensure_database(dwh)
    with connect(_bronze(dwh)) as conn, conn.cursor() as cur:
        if recreate:
            for schema in (SCHEMA, "silver", "snapshots", dwh.schema):
                log.warning("Dropping schema %s", schema)
                cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{SCHEMA}"')
        cur.execute(f'SET search_path TO "{SCHEMA}"')
        cur.execute(DDL)
    return {"database": dwh.dbname, "database_created": created_db, "schema": SCHEMA, "tables": list(TABLES),
            "recreated": recreate}


def _replace(dwh: WarehouseSettings, table: str, df: pd.DataFrame, where: str | None = None,
             params: dict | None = None) -> int:
    """Delete the rows of `table` matching `where` (all rows if None), then insert `df`, in one transaction."""
    with connect(_bronze(dwh)) as conn, conn.cursor() as cur:
        cur.execute(f"DELETE FROM {table}" + (f" WHERE {where}" if where else ""), params or {})
        deleted = cur.rowcount
        copy_dataframe(cur, df, table)
    log.info("bronze.%s: %s rows deleted, %s inserted", table, deleted, len(df))
    return deleted


# ---------------------------------------------------------------- OSM segments

def _lit(value: object) -> bool | None:
    if not isinstance(value, str):
        return None
    return value != "no"  # yes, 24/7, automatic, limited... -> lit


def _oneway(value: object, junction: object) -> bool | None:
    if isinstance(value, str):
        return True if value in ONEWAY_TRUE else False if value in ONEWAY_FALSE else None  # alternating...
    return junction in ROUNDABOUTS  # untagged: one-way only on roundabouts


def build_segments(streets: gpd.GeoDataFrame) -> pd.DataFrame:
    """One row per OSM way of the street layer, with the tags read into typed columns
    and the infra_code given by the OSM rules."""
    cycleway_cols = list(CYCLEWAY_TAGS)
    out = pd.DataFrame({
        "osm_way_id": streets["osm_way_id"].astype("Int64"),
        "street_name": streets["name"],
        "highway_class": streets["highway"],
        "ref": streets["ref"],
        "surface": streets["surface"],
        "maxspeed": streets["maxspeed"].map(parse_maxspeed).astype("Int64"),
        "lit": streets["lit"].map(_lit).astype("boolean"),
        "oneway": pd.Series([_oneway(o, j) for o, j in zip(streets["oneway"], streets["junction"], strict=True)],
                            dtype="boolean", index=streets.index),
        "cycleway": [";".join(f"{CYCLEWAY_TAGS[c]}={row[c]}" for c in cycleway_cols if isinstance(row[c], str))
                     or None for _, row in streets[cycleway_cols].iterrows()],
        "bicycle": streets["bicycle"],
        "length_m": streets["length_m"].round(1),
        "geom_wkt": shapely.to_wkt(streets.geometry.to_numpy(), rounding_precision=7),
    })
    tags = streets.rename(columns={"oneway_bicycle": "oneway:bicycle", **CYCLEWAY_TAGS})  # OSM tag names
    out["osm_infra_code"] = [
        infra_from_osm_tags(row)[0] or UNKNOWN
        for row in tags[["highway", "maxspeed", "oneway", "oneway:bicycle", *CYCLEWAY_TAGS.values()]]
        .to_dict(orient="records")
    ]
    return out[SEGMENT_COLUMNS]


def load_osm_segments(settings: Settings, dwh: WarehouseSettings) -> dict:
    """The streets of one OSM extract, replacing the rows of the same snapshot date."""
    pbf = settings.osm_pbf
    snapshot = osm_reference.snapshot_date(pbf)
    segments = build_segments(osm_reference.load_streets(settings))
    segments.insert(0, "osm_snapshot", snapshot.isoformat())
    replaced = _replace(dwh, "osm_segments", segments, "osm_snapshot = %(snapshot)s", {"snapshot": snapshot})
    return {"osm_extract": pbf.name, "snapshot": str(snapshot), "segments": len(segments),
            "named_segments": int(segments["street_name"].notna().sum()), "replaced_rows": replaced}


# ---------------------------------------------------------------- BAAC crashes

def read_crash_document(settings: Settings) -> pd.DataFrame:
    """One row per crash of the exported JSON: road_name, num_acc, infra_code, date."""
    path = files.output_json(settings)
    if not path.is_file():
        raise FileNotFoundError(f"{path} not found - run the BAAC pipeline first")
    document = json.loads(path.read_text(encoding="utf-8"))
    rows = [{"road_name": road, **crash} for road, crashes in document[ROOT_KEY].items() for crash in crashes]
    if any("num_acc" not in row for row in rows):
        raise BronzeLoadError(f"{path.name}: entries without num_acc (older format) - re-run the BAAC pipeline")
    df = pd.DataFrame(rows, columns=["road_name", "num_acc", "infra_code", "date"])
    duplicated = df.loc[df["num_acc"].duplicated(), "num_acc"].tolist()
    if duplicated:
        raise BronzeLoadError(f"duplicated num_acc in {path.name}: {duplicated}")
    return df


def build_crashes(settings: Settings) -> pd.DataFrame:
    """Crashes of the JSON, with their location and severity from the BAAC staging file."""
    crashes = read_crash_document(settings)
    staging = (read_parquet(files.cyclists_infra(settings)).drop_duplicates("num_acc")
               [["num_acc", "lat", "lon", "crash_is_severe", "road_name", "crash_infra_code", "crash_date"]])
    staging["num_acc"] = staging["num_acc"].astype(str)
    merged = crashes.merge(staging, on="num_acc", how="left", suffixes=("", "_staging"), indicator=True)

    unknown = merged.loc[merged["_merge"] == "left_only", "num_acc"].tolist()
    disagree = merged[(merged["_merge"] == "both") & (
        (merged["road_name"] != merged["road_name_staging"])
        | (merged["infra_code"] != merged["crash_infra_code"])
        | (merged["date"] != merged["crash_date"]))]["num_acc"].tolist()
    if unknown or disagree:
        raise BronzeLoadError(f"JSON and staging files come from different runs (unknown: {unknown[:5]}, "
                              f"disagreeing: {disagree[:5]}) - re-run the BAAC pipeline")
    out_of_year = merged.loc[~merged["date"].str.startswith(str(settings.year)), "num_acc"].tolist()
    if out_of_year:
        raise BronzeLoadError(f"crashes outside {settings.year}: {out_of_year[:5]}")

    return pd.DataFrame({
        "num_acc": merged["num_acc"],
        "crash_year": settings.year,
        "crash_date": merged["date"],
        "road_name": merged["road_name"],
        "infra_code": merged["infra_code"],
        "is_severe": merged["crash_is_severe"].astype("boolean"),
        "lat": merged["lat"].astype(float),
        "lon": merged["lon"].astype(float),
    })


def assign_ways(crashes: pd.DataFrame, segments: pd.DataFrame) -> pd.DataFrame:
    """osm_way_id of each crash: the nearest segment of its street (same normalised name).
    Crashes whose street has no segment get osm_way_id = NA (off the cycling network)."""
    crashes = crashes.assign(street_key=crashes["road_name"].map(normalise))
    named = segments[segments["street_name"].notna()]
    named = named.assign(street_key=named["street_name"].map(normalise))
    pairs = crashes.merge(named[["street_key", "osm_way_id", "geom_wkt"]], on="street_key", how="inner")

    points = gpd.GeoSeries(gpd.points_from_xy(pairs["lon"], pairs["lat"]), crs=WGS84, index=pairs.index)
    lines = gpd.GeoSeries.from_wkt(pairs["geom_wkt"], crs=WGS84, index=pairs.index)
    pairs["distance_m"] = points.to_crs(LAMBERT93).distance(lines.to_crs(LAMBERT93)).round(1)
    nearest = pairs.sort_values(["num_acc", "distance_m", "osm_way_id"]).drop_duplicates("num_acc")

    out = crashes.drop(columns="street_key").merge(nearest[["num_acc", "osm_way_id", "distance_m"]],
                                                   on="num_acc", how="left")
    out["osm_way_id"] = out["osm_way_id"].astype("Int64")
    return out


def load_crashes(settings: Settings, dwh: WarehouseSettings) -> dict:
    """The cyclist crashes of one BAAC year, replacing the rows of that year."""
    segments = build_segments(osm_reference.load_streets(settings))
    crashes = assign_ways(build_crashes(settings), segments)
    off_network = crashes.loc[crashes["osm_way_id"].isna(), ["num_acc", "road_name"]]
    if not off_network.empty:
        log.warning("%s crash(es) whose street is not in the OSM layer: %s", len(off_network),
                    off_network.to_dict("records"))
    far = crashes[crashes["distance_m"] > MAX_EXPECTED_DISTANCE_M]
    if not far.empty:
        log.warning("%s crash(es) more than %s m from their street: %s", len(far), MAX_EXPECTED_DISTANCE_M,
                    far[["num_acc", "road_name", "distance_m"]].to_dict("records"))
    replaced = _replace(dwh, "baac_crashes", crashes, "crash_year = %(year)s", {"year": settings.year})
    return {"year": settings.year, "crashes": len(crashes), "severe": int(crashes["is_severe"].sum()),
            "off_network": off_network.to_dict("records"),
            "median_distance_m": float(crashes["distance_m"].median()), "replaced_rows": replaced}


# ---------------------------------------------------------------- Vélo'v and Grand Lyon

def load_velov_polls(settings: Settings, dwh: WarehouseSettings) -> dict:
    """Export the Vélo'v polls from the landing store (MongoDB, or the JSONL files when
    MONGO_URI is not set) to bronze, one row per station and poll. Incremental: only the
    polls newer than the latest one already in bronze are copied."""
    with connect(_bronze(dwh)) as conn, conn.cursor() as cur:
        cur.execute("SELECT max(polled_at) FROM velov_status_readings")
        latest = cur.fetchone()[0]
        polls = velov_stats.read_polls(settings, since=latest)
        rows = polls[["station_id", "polled_at", "last_reported", "bikes", "docks", "is_renting", "is_returning"]]
        copy_dataframe(cur, rows, "velov_status_readings")
        cur.execute("SELECT count(*), count(DISTINCT polled_at), max(polled_at) FROM velov_status_readings")
        total, total_polls, last = cur.fetchone()
    source = f"MongoDB {settings.mongo_db}.station_status" if settings.mongo_uri else "JSONL files"
    log.info("bronze.velov_status_readings: %s readings of %s new polls from %s", len(rows),
             rows["polled_at"].nunique() if len(rows) else 0, source)
    return {"source": source, "new_polls": int(rows["polled_at"].nunique()) if len(rows) else 0,
            "new_readings": len(rows), "polls_in_bronze": total_polls, "readings_in_bronze": total,
            "latest_poll": str(last)}


def load_velov(settings: Settings, dwh: WarehouseSettings) -> dict:
    """Station days (replacing the days of the staging file) and the station <-> street pairs
    of the current station list (replacing all pairs)."""
    folder = settings.source_staging_dir("velov")
    days = read_parquet(folder / "station_days.parquet")
    pairs = read_parquet(folder / "segment_stations.parquet")[["osm_way_id", "station_id"]].drop_duplicates()
    day_list = sorted(days["day"].astype(str).unique().tolist())
    _replace(dwh, "velov_station_days",
             days[["station_id", "day", "n_polls", "avg_bikes", "avg_docks", "daily_departures",
                   "pct_time_empty", "pct_time_full"]],
             "day = ANY(%(days)s::date[])", {"days": day_list})
    _replace(dwh, "velov_station_segments", pairs)
    return {"station_days": len(days), "days": day_list, "stations": int(days["station_id"].nunique()),
            "station_street_pairs": len(pairs)}


def load_grandlyon_lanes(settings: Settings, dwh: WarehouseSettings) -> dict:
    """Grand Lyon cycle lanes matched to OSM streets (one row per street), replacing all rows."""
    lanes = read_parquet(settings.source_staging_dir("grandlyon") / "segment_lanes.parquet")
    lanes = lanes[["osm_way_id", "gl_infra_code", "gl_coverage", "gl_calm_zone", "osm_infra_code", "sources_agree"]]
    _replace(dwh, "grandlyon_segment_lanes", lanes)
    return {"streets_with_lane": len(lanes), "sources_agree_share": round(float(lanes["sources_agree"].mean()), 3)
            if len(lanes) else None}
