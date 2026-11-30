"""Data-quality checks of the Vélo'v polls (Data/output/velov/velov_quality.json)."""

from __future__ import annotations

from datetime import datetime, timezone

import geopandas as gpd

from bikeability.config import Settings
from bikeability.io_utils import read_parquet, write_json


class DataQualityError(RuntimeError):
    pass


def run(settings: Settings) -> dict:
    folder = settings.source_staging_dir("velov")
    polls = read_parquet(folder / "polls.parquet")
    stations = gpd.read_parquet(folder / "stations.parquet")
    capacity = polls.merge(stations[["station_id", "capacity"]], on="station_id", how="left")
    over = capacity[capacity["capacity"].notna() & (capacity["bikes"] + capacity["docks"] > capacity["capacity"])]
    unknown = sorted(set(polls["station_id"]) - set(stations["station_id"]))
    closed = round(float(polls["is_closed"].mean()), 3) if len(polls) else None
    checks = [
        {"name": "polls_present", "severity": "error", "passed": len(polls) > 0, "value": len(polls),
         "expected": "> 0 readings"},
        {"name": "bikes_plus_docks_within_capacity", "severity": "warning", "passed": len(over) == 0,
         "value": len(over), "expected": "0 readings above the station capacity"},
        {"name": "status_stations_known", "severity": "warning", "passed": not unknown, "value": unknown[:20],
         "expected": "every polled station in the station snapshot"},
        {"name": "closed_share", "severity": "warning", "passed": closed is None or closed <= 0.1, "value": closed,
         "expected": "<= 0.1 of the readings from closed stations"},
    ]
    failed = [c["name"] for c in checks if c["severity"] == "error" and not c["passed"]]
    write_json({"checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "checks": checks,
                "failed_errors": failed}, settings.source_output_dir("velov") / "velov_quality.json")
    if failed:
        raise DataQualityError(f"Vélo'v checks failed: {failed}")
    return {"failed_errors": failed, "warnings": [c["name"] for c in checks if not c["passed"]]}
