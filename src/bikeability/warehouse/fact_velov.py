"""fact_segment_velov - Vélo'v measures per segment and day.

For every street with Vélo'v stations within 300 m (bikeability.velov.matching), and every day
those stations were polled:

velov_station_count   stations polled that day
avg_bikes, avg_docks  bikes / free docks available on average, summed over those stations
avg_daily_departures  estimated rentals of the day, summed over those stations

Idempotent: the rows of the days found in the polls are replaced.
"""

from __future__ import annotations

import logging

import pandas as pd

from bikeability.config import Settings
from bikeability.io_utils import read_parquet
from bikeability.warehouse.db import WarehouseSettings, connect, copy_dataframe

log = logging.getLogger(__name__)


def build(settings: Settings) -> pd.DataFrame:
    folder = settings.source_staging_dir("velov")
    pairs = read_parquet(folder / "segment_stations.parquet")
    days = read_parquet(folder / "station_days.parquet")
    joined = pairs.merge(days, on="station_id")
    return joined.groupby(["osm_way_id", "day"]).agg(
        velov_station_count=("station_id", "nunique"), avg_bikes=("avg_bikes", "sum"),
        avg_docks=("avg_docks", "sum"), avg_daily_departures=("daily_departures", "sum"),
    ).reset_index().round({"avg_bikes": 2, "avg_docks": 2, "avg_daily_departures": 2})


def load(settings: Settings, dwh: WarehouseSettings) -> dict:
    rows = build(settings)
    with connect(dwh) as conn, conn.cursor() as cur:
        cur.execute("""CREATE TEMP TABLE stg_velov (osm_way_id bigint, day date, velov_station_count integer,
                       avg_bikes numeric, avg_docks numeric, avg_daily_departures numeric) ON COMMIT DROP""")
        copy_dataframe(cur, rows, "stg_velov")
        cur.execute("""DELETE FROM fact_segment_velov
                       WHERE date_key IN (SELECT DISTINCT to_char(day, 'YYYYMMDD')::int FROM stg_velov)""")
        cur.execute("""
            INSERT INTO fact_segment_velov
                   (date_key, segment_key, velov_station_count, avg_bikes, avg_docks, avg_daily_departures)
            SELECT dd.date_key, ds.segment_key, v.velov_station_count, v.avg_bikes, v.avg_docks,
                   v.avg_daily_departures
            FROM stg_velov v
            JOIN dim_date dd ON dd.full_date = v.day
            JOIN dim_segment ds ON ds.osm_way_id = v.osm_way_id AND v.day BETWEEN ds.valid_from AND ds.valid_to""")
        inserted = cur.rowcount
        cur.execute("SELECT count(DISTINCT v.day) FROM stg_velov v LEFT JOIN dim_date dd ON dd.full_date = v.day "
                    "WHERE dd.date_key IS NULL")
        days_without_date = cur.fetchone()[0]
    summary = {"rows": inserted, "streets": int(rows["osm_way_id"].nunique()) if len(rows) else 0,
               "days": int(rows["day"].nunique()) if len(rows) else 0, "days_outside_dim_date": days_without_date}
    log.info("fact_segment_velov: %s", summary)
    return summary
