"""Crash measures of fact_segment_bikeability, from the BAAC JSON document.

Source: Data/output/baac/bike_crashes_grand_lyon_<year>.json
({"Accidents": {road: [{osm_way_id: [ways of the road]}, {num_acc, osm_way_id, infra_code,
date}, ...]}}): the segment of a crash is its ``osm_way_id``, which must be one of the
road's ways. The JSON does not carry the severity: it is looked up by num_acc in
the staging file of the same pipeline run (06_cyclists_infra.parquet), after checking
that road, segment, date and infra_code agree with the JSON.

Grain: one segment x one day x one infrastructure. Measures:
crash_count, crash_severe_count (a cyclist killed or hospitalised), crash_rate_per_km
(crash_count / segment length; not additive).

The segment version is the one valid on the crash date (SCD 2 point-in-time join).
Idempotent: the crash measures of the year are reset, then re-inserted; rows left
without any measure are deleted. Other measures of the table are never touched.
"""

from __future__ import annotations

import json
import logging

import pandas as pd

from bikeability.baac import files
from bikeability.baac.export import ROOT_KEY, WAYS_KEY
from bikeability.config import Settings
from bikeability.io_utils import read_parquet
from bikeability.warehouse.db import WarehouseSettings, connect, copy_dataframe

log = logging.getLogger(__name__)

CRASH_MEASURES = ("crash_count", "crash_severe_count", "crash_rate_per_km")
OTHER_MEASURES = ("avg_gradient_pct", "max_gradient_pct", "car_daily_flow", "bike_parking_spaces", "pump_count",
                  "sources_agree", "s_infra", "s_safety", "s_traffic", "s_slope", "s_services", "bikeability_index")


class CrashLoadError(RuntimeError):
    pass


def read_crash_document(settings: Settings) -> pd.DataFrame:
    """One row per crash of the JSON: road_name, num_acc, osm_way_id, infra_code, date."""
    path = files.output_json(settings)
    if not path.is_file():
        raise FileNotFoundError(f"{path} not found - run the BAAC pipeline first")
    document = json.loads(path.read_text(encoding="utf-8"))
    rows = []
    for road, entries in document[ROOT_KEY].items():
        # First document: the OSM ways of the road; then one document per crash.
        if not entries or "num_acc" in entries[0] or not isinstance(entries[0].get(WAYS_KEY), list):
            raise CrashLoadError(f"{path.name}: road {road!r} does not start with its list of {WAYS_KEY} "
                                 "(older format) - re-run the BAAC pipeline")
        road_ways = set(entries[0][WAYS_KEY])
        for crash in entries[1:]:
            way = crash.get("osm_way_id")
            if way is not None and way not in road_ways:
                raise CrashLoadError(f"crash {crash['num_acc']}: way {way} not in the ways of {road!r}")
            rows.append({"road_name": road, **crash})
    df = pd.DataFrame(rows, columns=["road_name", "num_acc", "osm_way_id", "infra_code", "date"])
    df["osm_way_id"] = df["osm_way_id"].astype("Int64")
    duplicated = df.loc[df["num_acc"].duplicated(), "num_acc"].tolist()
    if duplicated:
        raise CrashLoadError(f"duplicated num_acc in {path.name}: {duplicated}")
    return df


def build_crashes(settings: Settings) -> pd.DataFrame:
    """JSON crashes + severity from the pipeline staging file."""
    crashes = read_crash_document(settings)
    staging = (read_parquet(files.cyclists_infra(settings)).drop_duplicates("num_acc")
               [["num_acc", "osm_way_id", "crash_is_severe", "road_name", "crash_infra_code", "crash_date"]])
    staging["num_acc"] = staging["num_acc"].astype(str)
    staging["osm_way_id"] = staging["osm_way_id"].astype("Int64")
    merged = crashes.merge(staging, on="num_acc", how="left", suffixes=("", "_staging"), indicator=True)

    unknown = merged.loc[merged["_merge"] == "left_only", "num_acc"].tolist()
    same_way = (merged["osm_way_id"] == merged["osm_way_id_staging"]).fillna(
        merged["osm_way_id"].isna() & merged["osm_way_id_staging"].isna())
    disagree = merged[(merged["_merge"] == "both") & (
        (merged["road_name"] != merged["road_name_staging"])
        | ~same_way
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
        "crash_date": merged["date"],
        "osm_way_id": merged["osm_way_id"].astype("Int64"),
        "infra_code": merged["infra_code"],
        "is_severe": merged["crash_is_severe"].astype("boolean"),
    })


def load(settings: Settings, dwh: WarehouseSettings) -> dict:
    crashes = build_crashes(settings)
    without_segment = crashes.loc[crashes["osm_way_id"].isna(), "num_acc"].tolist()
    if without_segment:
        log.warning("%s crash(es) not matched to an OSM segment, not loaded: %s", len(without_segment), without_segment)
    crashes = crashes[crashes["osm_way_id"].notna()]
    year = {"first": settings.year * 10000 + 101, "last": settings.year * 10000 + 1231}

    with connect(dwh) as conn, conn.cursor() as cur:
        cur.execute("""CREATE TEMP TABLE stg_crash (num_acc text, crash_date date, osm_way_id bigint,
                                                    infra_code text, is_severe boolean) ON COMMIT DROP""")
        copy_dataframe(cur, crashes, "stg_crash")

        # Every crash must find its day, its segment version and its infrastructure.
        cur.execute("""SELECT c.num_acc, dd.date_key IS NULL, ds.segment_key IS NULL, di.infra_key IS NULL
                       FROM stg_crash c
                       LEFT JOIN dim_date dd ON dd.full_date = c.crash_date
                       LEFT JOIN dim_segment ds ON ds.osm_way_id = c.osm_way_id
                                               AND c.crash_date BETWEEN ds.valid_from AND ds.valid_to
                       LEFT JOIN dim_infrastructure di ON di.infra_code = c.infra_code
                       WHERE dd.date_key IS NULL OR ds.segment_key IS NULL OR di.infra_key IS NULL""")
        orphans = cur.fetchall()
        if orphans:
            raise CrashLoadError(f"{len(orphans)} crash(es) without dimension row (num_acc, no date, no segment, "
                                 f"no infra): {orphans[:5]} - load the dimensions first")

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
            JOIN dim_segment ds ON ds.osm_way_id = c.osm_way_id
                               AND c.crash_date BETWEEN ds.valid_from AND ds.valid_to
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

    summary = {"year": settings.year, "crashes_in_json": len(crashes) + len(without_segment),
               "crashes_loaded": int(total), "severe_crashes": int(severe), "fact_rows": rows,
               "segments_with_crashes": segments, "stale_rows_deleted": removed,
               "crashes_without_segment": without_segment}
    log.info("fact_segment_bikeability (crashes): %s", summary)
    return summary
