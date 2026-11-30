"""Vélo'v stations within RADIUS_M of every OSM street."""

from __future__ import annotations

import logging

import geopandas as gpd

from bikeability import osm_reference
from bikeability.config import LAMBERT93, Settings
from bikeability.io_utils import write_parquet

log = logging.getLogger(__name__)

RADIUS_M = 300.0


def run(settings: Settings) -> dict:
    streets = osm_reference.load_streets(settings).to_crs(LAMBERT93)
    stations = gpd.read_parquet(settings.source_staging_dir("velov") / "stations.parquet")
    zones = stations[["station_id", "geometry"]].copy()
    zones["geometry"] = stations.buffer(RADIUS_M)
    pairs = gpd.sjoin(streets[["osm_way_id", "geometry"]], zones, predicate="intersects")
    pairs = pairs[["osm_way_id", "station_id"]].drop_duplicates().reset_index(drop=True)
    write_parquet(pairs, settings.source_staging_dir("velov") / "segment_stations.parquet")
    summary = {"stations": len(stations), "streets_near_a_station": int(pairs["osm_way_id"].nunique()),
               "pairs": len(pairs)}
    log.info("Vélo'v stations matched: %s", summary)
    return summary
