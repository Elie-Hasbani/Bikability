"""Crash measures of fact_segment_bikeability, from the BAAC JSON document.

Source: Data/output/baac/bike_crashes_grand_lyon_<year>.json
({"Accidents": {road name: [{num_acc, infra_code, date}, ...]}}).

The link between a crash and the warehouse is the **street name**: the road name of
the JSON and dim_segment.street_name are compared after normalisation (case, accents,
punctuation: bikeability.street_names.normalise). A street is made of several segments
(OSM ways): the crash goes to the segment of its street, valid on the crash date (SCD 2),
that is the nearest to the crash location.

The JSON carries neither the crash location nor the severity: both are looked up by
num_acc in the staging file of the same pipeline run (06_cyclists_infra.parquet),
after checking that road, date and infra_code agree with the JSON.

Grain: one segment x one day x one infrastructure. Measures: crash_count,
crash_severe_count (a cyclist killed or hospitalised), crash_rate_per_km
(crash_count / segment length; not additive).

A crash whose street is not in dim_segment (it happened off the cycling network: a
motorway, a street with bicycle=no; or OSM has no name for it) cannot be attached to a
segment: it is reported in the summary and the log, not loaded.

Idempotent: the crash measures of the year are reset, then re-inserted; rows left
without any measure are deleted. Other measures of the table are never touched.
"""

from __future__ import annotations

import json
import logging

import geopandas as gpd
import pandas as pd

from bikeability.baac import files
from bikeability.baac.export import ROOT_KEY
from bikeability.config import LAMBERT93, WGS84, Settings
from bikeability.io_utils import read_parquet
from bikeability.street_names import normalise
from bikeability.warehouse.db import WarehouseSettings, connect, copy_dataframe

log = logging.getLogger(__name__)

CRASH_MEASURES = ("crash_count", "crash_severe_count", "crash_rate_per_km")
OTHER_MEASURES = ("avg_gradient_pct", "max_gradient_pct", "car_daily_flow", "bike_parking_spaces", "pump_count",
                  "sources_agree", "s_infra", "s_safety", "s_traffic", "s_slope", "s_services", "bikeability_index")
# A crash farther than this from every segment of its street is reported (data problem).
MAX_EXPECTED_DISTANCE_M = 500.0


class CrashLoadError(RuntimeError):
    pass


def read_crash_document(settings: Settings) -> pd.DataFrame:
    """One row per crash of the JSON: road_name, num_acc, infra_code, date."""
    path = files.output_json(settings)
    if not path.is_file():
        raise FileNotFoundError(f"{path} not found - run the BAAC pipeline first")
    document = json.loads(path.read_text(encoding="utf-8"))
    rows = [{"road_name": road, **crash} for road, crashes in document[ROOT_KEY].items() for crash in crashes]
    if any("num_acc" not in row for row in rows):
        raise CrashLoadError(f"{path.name}: entries without num_acc (older format) - re-run the BAAC pipeline")
    df = pd.DataFrame(rows, columns=["road_name", "num_acc", "infra_code", "date"])
    duplicated = df.loc[df["num_acc"].duplicated(), "num_acc"].tolist()
    if duplicated:
        raise CrashLoadError(f"duplicated num_acc in {path.name}: {duplicated}")
    return df


def build_crashes(settings: Settings) -> pd.DataFrame:
    """JSON crashes + location and severity from the pipeline staging file."""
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
        raise CrashLoadError(f"JSON and staging files come from different runs (unknown: {unknown[:5]}, "
                             f"disagreeing: {disagree[:5]}) - re-run the BAAC pipeline")
    out_of_year = merged.loc[~merged["date"].str.startswith(str(settings.year)), "num_acc"].tolist()
    if out_of_year:
        raise CrashLoadError(f"crashes outside {settings.year}: {out_of_year[:5]}")

    return pd.DataFrame({
        "num_acc": merged["num_acc"],
        "road_name": merged["road_name"],
        "crash_date": pd.to_datetime(merged["date"]).dt.date,
        "infra_code": merged["infra_code"],
        "is_severe": merged["crash_is_severe"].astype("boolean"),
        "lat": merged["lat"].astype(float),
        "lon": merged["lon"].astype(float),
    })


def read_named_segments(cur) -> pd.DataFrame:
    """Every version of every named segment of dim_segment."""
    cur.execute("SELECT segment_key, street_name, valid_from, valid_to, geom_wkt "
                "FROM dim_segment WHERE street_name IS NOT NULL")
    return pd.DataFrame(cur.fetchall(), columns=["segment_key", "street_name", "valid_from", "valid_to", "geom_wkt"])


def assign_segments(crashes: pd.DataFrame, segments: pd.DataFrame) -> pd.DataFrame:
    """segment_key of each crash: nearest segment of its street (normalised name) valid on the crash date.

    Crashes whose street has no segment are returned with segment_key = NA.
    """
    crashes = crashes.assign(street_key=crashes["road_name"].map(normalise))
    segments = segments.assign(street_key=segments["street_name"].map(normalise))
    pairs = crashes.merge(segments[["street_key", "segment_key", "valid_from", "valid_to", "geom_wkt"]],
                          on="street_key", how="inner")
    pairs = pairs[(pairs["valid_from"] <= pairs["crash_date"]) & (pairs["crash_date"] <= pairs["valid_to"])]

    points = gpd.GeoSeries(gpd.points_from_xy(pairs["lon"], pairs["lat"]), crs=WGS84, index=pairs.index)
    lines = gpd.GeoSeries.from_wkt(pairs["geom_wkt"], crs=WGS84, index=pairs.index)
    pairs["distance_m"] = points.to_crs(LAMBERT93).distance(lines.to_crs(LAMBERT93)).round(1)
    nearest = pairs.sort_values(["num_acc", "distance_m", "segment_key"]).drop_duplicates("num_acc")

    out = crashes.merge(nearest[["num_acc", "segment_key", "distance_m"]], on="num_acc", how="left")
    out["segment_key"] = out["segment_key"].astype("Int64")
    return out


def load(settings: Settings, dwh: WarehouseSettings) -> dict:
    crashes = build_crashes(settings)
    year = {"first": settings.year * 10000 + 101, "last": settings.year * 10000 + 1231}

    with connect(dwh) as conn, conn.cursor() as cur:
        crashes = assign_segments(crashes, read_named_segments(cur))
        # A crash whose street is not in dim_segment happened off the cycling network (motorway,
        # street with bicycle=no...) or its road name only comes from BAAC: reported, not loaded.
        off_network = crashes.loc[crashes["segment_key"].isna(), ["num_acc", "road_name"]]
        if not off_network.empty:
            log.warning("%s crash(es) not loaded, street not in dim_segment: %s", len(off_network),
                        off_network.to_dict("records"))
        crashes = crashes[crashes["segment_key"].notna()]
        far = crashes[crashes["distance_m"] > MAX_EXPECTED_DISTANCE_M]
        if not far.empty:
            log.warning("%s crash(es) more than %s m from their street: %s", len(far), MAX_EXPECTED_DISTANCE_M,
                        far[["num_acc", "road_name", "distance_m"]].to_dict("records"))

        cur.execute("""CREATE TEMP TABLE stg_crash (num_acc text, crash_date date, segment_key bigint,
                                                    infra_code text, is_severe boolean) ON COMMIT DROP""")
        copy_dataframe(cur, crashes[["num_acc", "crash_date", "segment_key", "infra_code", "is_severe"]], "stg_crash")

        # Every crash must find its day and its infrastructure.
        cur.execute("""SELECT c.num_acc, dd.date_key IS NULL, di.infra_key IS NULL
                       FROM stg_crash c
                       LEFT JOIN dim_date dd ON dd.full_date = c.crash_date
                       LEFT JOIN dim_infrastructure di ON di.infra_code = c.infra_code
                       WHERE dd.date_key IS NULL OR di.infra_key IS NULL""")
        orphans = cur.fetchall()
        if orphans:
            raise CrashLoadError(f"{len(orphans)} crash(es) without dimension row (num_acc, no date, no infra): "
                                 f"{orphans[:5]} - load the dimensions first")

        reset = ", ".join(f"{m} = NULL" for m in CRASH_MEASURES)
        cur.execute(f"UPDATE fact_segment_bikeability SET {reset} "
                    "WHERE date_key BETWEEN %(first)s AND %(last)s", year)
        cur.execute("""
            INSERT INTO fact_segment_bikeability
                   (date_key, segment_key, infra_key, crash_count, crash_severe_count, crash_rate_per_km)
            SELECT dd.date_key, ds.segment_key, di.infra_key,
                   count(*),
                   count(*) FILTER (WHERE c.is_severe),
                   round(count(*) * 1000.0 / NULLIF(ds.length_m, 0), 3)
            FROM stg_crash c
            JOIN dim_date dd ON dd.full_date = c.crash_date
            JOIN dim_segment ds ON ds.segment_key = c.segment_key
            JOIN dim_infrastructure di ON di.infra_code = c.infra_code
            GROUP BY dd.date_key, ds.segment_key, di.infra_key, ds.length_m
            ON CONFLICT (date_key, segment_key, infra_key) DO UPDATE SET
                crash_count = EXCLUDED.crash_count,
                crash_severe_count = EXCLUDED.crash_severe_count,
                crash_rate_per_km = EXCLUDED.crash_rate_per_km,
                loaded_at = now()""")
        empty = " AND ".join(f"{m} IS NULL" for m in (*CRASH_MEASURES, *OTHER_MEASURES))
        cur.execute(f"DELETE FROM fact_segment_bikeability "
                    f"WHERE date_key BETWEEN %(first)s AND %(last)s AND {empty}", year)
        removed = cur.rowcount

        cur.execute("""SELECT count(*), coalesce(sum(crash_count), 0), coalesce(sum(crash_severe_count), 0),
                              count(DISTINCT segment_key)
                       FROM fact_segment_bikeability
                       WHERE date_key BETWEEN %(first)s AND %(last)s AND crash_count IS NOT NULL""", year)
        rows, total, severe, segments = cur.fetchone()
        if total != len(crashes):
            raise CrashLoadError(f"{total} crashes in the fact table for {settings.year}, {len(crashes)} expected")

    summary = {"year": settings.year, "crashes_in_json": len(crashes) + len(off_network),
               "crashes_loaded": int(total),
               "crashes_not_loaded_off_network": off_network.to_dict("records"),
               "severe_crashes": int(severe), "fact_rows": rows, "segments_with_crashes": segments,
               "streets_with_crashes": int(crashes["road_name"].map(normalise).nunique()),
               "median_distance_to_segment_m": float(crashes["distance_m"].median()),
               "max_distance_to_segment_m": float(crashes["distance_m"].max()),
               "stale_rows_deleted": removed}
    log.info("fact_segment_bikeability (crashes): %s", summary)
    return summary
