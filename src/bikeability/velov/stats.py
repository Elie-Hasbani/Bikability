from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

import geopandas as gpd
import pandas as pd

from bikeability.config import LAMBERT93, WGS84, Settings
from bikeability.io_utils import write_parquet

log = logging.getLogger(__name__)

MAX_GAP_MIN = 30
LOCAL_TZ = "Europe/Paris"


def timestamp(value) -> pd.Timestamp | None:
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        return pd.Timestamp(datetime.fromtimestamp(value, tz=timezone.utc))
    return pd.Timestamp(str(value).replace("Z", "+00:00"))


def text(value) -> str | None:
    if isinstance(value, list):
        value = value[0].get("text") if value else None
    return " ".join(str(value).split()) if value is not None else None


def parse_status_line(line: str) -> list[dict]:
    return parse_status_record(json.loads(line))


def parse_status_record(record: dict) -> list[dict]:
    """One row per installed station of a poll ({polled_at, payload}, from MongoDB or a JSONL line)."""
    polled_at = timestamp(record["polled_at"])
    rows = []
    for s in record["payload"].get("data", {}).get("stations", []):
        bikes = s.get("num_bikes_available", s.get("num_vehicles_available"))
        docks = s.get("num_docks_available")
        if s.get("station_id") is None or bikes is None or docks is None or s.get("is_installed") is False:
            continue
        rows.append({"station_id": str(s["station_id"]), "polled_at": polled_at,
                     "last_reported": timestamp(s.get("last_reported")), "bikes": int(bikes), "docks": int(docks),
                     "is_renting": s.get("is_renting"), "is_returning": s.get("is_returning")})
    return rows


def read_polls(settings: Settings, since: datetime | None = None) -> pd.DataFrame:
    """Every station reading of the polls (after `since` when given): from MongoDB when
    MONGO_URI is set, else from the JSONL files of Data/Velov/status."""
    rows = []
    if settings.mongo_uri:
        from bikeability.velov import store

        for record in store.iter_polls(settings, since):
            rows += parse_status_record(record)
    else:
        for path in sorted((settings.velov_raw_dir / "status").glob("*.jsonl")):
            for line in path.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    rows += parse_status_line(line)
    polls = pd.DataFrame(rows, columns=["station_id", "polled_at", "last_reported", "bikes", "docks",
                                        "is_renting", "is_returning"])
    if polls.empty:
        return polls.assign(is_closed=pd.Series(dtype=bool))
    polls["polled_at"] = pd.to_datetime(polls["polled_at"], utc=True)
    polls["last_reported"] = pd.to_datetime(polls["last_reported"], utc=True)
    polls["is_closed"] = polls["is_renting"].isin([False, 0]) & polls["is_returning"].isin([False, 0])
    if since is not None:
        polls = polls[polls["polled_at"] > pd.Timestamp(since)]
    return polls.drop_duplicates(["station_id", "polled_at"]).sort_values(["station_id", "polled_at"])


def station_days(polls: pd.DataFrame) -> pd.DataFrame:
    p = polls[~polls["is_closed"]].copy()
    p["day"] = p["polled_at"].dt.tz_convert(LOCAL_TZ).dt.date
    grouped = p.groupby(["station_id", "day"])
    p["prev_bikes"] = grouped["bikes"].shift()
    p["gap_s"] = grouped["polled_at"].diff().dt.total_seconds()
    usable = p["gap_s"].notna() & (p["gap_s"] <= MAX_GAP_MIN * 60)
    p["drop"] = (p["prev_bikes"] - p["bikes"]).clip(lower=0).where(usable, 0)
    p["observed_s"] = p["gap_s"].where(usable, 0)
    days = p.groupby(["station_id", "day"]).agg(
        n_polls=("bikes", "size"), avg_bikes=("bikes", "mean"), avg_docks=("docks", "mean"),
        drops=("drop", "sum"), observed_s=("observed_s", "sum"),
        time_empty=("bikes", lambda b: (b == 0).mean()), time_full=("docks", lambda d: (d == 0).mean()),
    ).reset_index()
    days["daily_departures"] = (days["drops"] * 86400 / days["observed_s"].where(days["observed_s"] > 0)).round(1)
    days["avg_bikes"] = days["avg_bikes"].round(2)
    days["avg_docks"] = days["avg_docks"].round(2)
    days["pct_time_empty"] = (100 * days.pop("time_empty")).round(1)
    days["pct_time_full"] = (100 * days.pop("time_full")).round(1)
    return days.drop(columns=["drops", "observed_s"])


def read_stations(settings: Settings) -> gpd.GeoDataFrame:
    files = sorted((settings.velov_raw_dir / "stations").glob("stations_*.json"))
    if not files:
        raise FileNotFoundError(f"no station snapshot in {settings.velov_raw_dir / 'stations'} - run download_stations")
    payload = json.loads(files[-1].read_text(encoding="utf-8"))
    rows = [{"station_id": str(s["station_id"]), "name": text(s.get("name")), "address": text(s.get("address")),
             "capacity": s.get("capacity"), "lon": float(s["lon"]), "lat": float(s["lat"])}
            for s in payload.get("data", {}).get("stations", [])
            if s.get("station_id") is not None and s.get("lat") is not None and s.get("lon") is not None]
    df = pd.DataFrame(rows)
    return gpd.GeoDataFrame(df, geometry=gpd.points_from_xy(df["lon"], df["lat"]), crs=WGS84)


def run(settings: Settings) -> dict:
    polls = read_polls(settings)
    stations = read_stations(settings)
    days = station_days(polls)
    out_dir = settings.source_staging_dir("velov")
    write_parquet(polls, out_dir / "polls.parquet")
    write_parquet(days, out_dir / "station_days.parquet")
    write_parquet(stations.to_crs(LAMBERT93), out_dir / "stations.parquet")
    summary = {
        "polls": int(polls["polled_at"].nunique()) if len(polls) else 0,
        "readings": len(polls),
        "closed_share": round(float(polls["is_closed"].mean()), 3) if len(polls) else None,
        "stations": len(stations),
        "station_days": len(days),
        "days": sorted({str(d) for d in days["day"]}) if len(days) else [],
    }
    log.info("Vélo'v station days: %s", summary)
    return summary
