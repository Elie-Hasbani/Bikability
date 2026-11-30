"""Step 3 - attach the built Grand Lyon lanes to the OSM streets.

A lane matches a street when the street lies at least MIN_COVERAGE of its length within
BUFFER_M of the lane and both run in the same direction (within MAX_ANGLE_DEG). When several
lanes match a street, the most protective infra_code wins. sources_agree compares it with
the code read from the OSM tags (dim_segment.osm_infra_code).
"""

from __future__ import annotations

import logging

import geopandas as gpd
import numpy as np
import pandas as pd
import shapely

from bikeability import osm_reference
from bikeability.config import LAMBERT93, Settings
from bikeability.grandlyon import files
from bikeability.infrastructure import INFRA_TYPES, UNKNOWN, infra_from_osm_tags
from bikeability.io_utils import write_parquet

log = logging.getLogger(__name__)

BUFFER_M = 10.0
MIN_COVERAGE = 0.5
MAX_ANGLE_DEG = 20.0
RANK = {code: i for i, code in enumerate(INFRA_TYPES)}  # INFRA_TYPES runs from most to least protective


def bearing(lines: np.ndarray) -> np.ndarray:
    start, end = shapely.get_point(lines, 0), shapely.get_point(lines, -1)
    dx = shapely.get_x(end) - shapely.get_x(start)
    dy = shapely.get_y(end) - shapely.get_y(start)
    return np.degrees(np.arctan2(dy, dx)) % 180


def local_bearing(lanes: np.ndarray, points: np.ndarray, step: float = 5.0) -> np.ndarray:
    """Direction of each lane around the point of it nearest to `points`."""
    at = shapely.line_locate_point(lanes, points)
    a = shapely.line_interpolate_point(lanes, np.maximum(at - step, 0))
    b = shapely.line_interpolate_point(lanes, np.minimum(at + step, shapely.length(lanes)))
    dx, dy = shapely.get_x(b) - shapely.get_x(a), shapely.get_y(b) - shapely.get_y(a)
    return np.degrees(np.arctan2(dy, dx)) % 180


def angle_gap(a: np.ndarray, b: np.ndarray) -> np.ndarray:
    d = np.abs(a - b) % 180
    return np.minimum(d, 180 - d)


def match(streets: gpd.GeoDataFrame, lanes: gpd.GeoDataFrame) -> pd.DataFrame:
    """One row per street matched by at least one lane (both inputs in Lambert-93)."""
    pieces = lanes.explode(index_parts=False).reset_index(drop=True)
    pieces = pieces[pieces.geom_type == "LineString"]
    rows = []
    for column in ("infra_code", "infra_code2"):
        coded = pieces[pieces[column].notna()]
        if coded.empty:
            continue
        zones = gpd.GeoDataFrame({"lane": coded.index, "code": coded[column], "gid": coded["gid"],
                                  "calm_zone": coded["calm_zone"]}, geometry=coded.buffer(BUFFER_M), crs=LAMBERT93)
        pairs = gpd.sjoin(streets[["osm_way_id", "geometry"]], zones, predicate="intersects")
        if pairs.empty:
            continue
        street_geom = streets.geometry.loc[pairs.index].to_numpy()
        zone_geom = zones.geometry.loc[pairs["index_right"]].to_numpy()
        lane_geom = pieces.geometry.loc[pairs["lane"]].to_numpy()
        covered = shapely.length(shapely.intersection(street_geom, zone_geom)) / np.maximum(
            shapely.length(street_geom), 0.1)
        middle = shapely.line_interpolate_point(street_geom, 0.5, normalized=True)
        gap = angle_gap(bearing(street_geom), local_bearing(lane_geom, middle))
        rows.append(pd.DataFrame({"osm_way_id": pairs["osm_way_id"].to_numpy(), "code": pairs["code"].to_numpy(),
                                  "gid": pairs["gid"].to_numpy(), "calm_zone": pairs["calm_zone"].to_numpy(),
                                  "coverage": covered, "angle_gap": gap}))
    if not rows:
        return pd.DataFrame(columns=["osm_way_id", "gl_infra_code", "gl_coverage", "gl_gids", "gl_calm_zone"])
    pairs = pd.concat(rows, ignore_index=True)
    pairs = pairs[(pairs["coverage"] >= MIN_COVERAGE) & (pairs["angle_gap"] <= MAX_ANGLE_DEG)]
    pairs = pairs.assign(rank=pairs["code"].map(RANK)).sort_values(["osm_way_id", "rank", "coverage"],
                                                                     ascending=[True, True, False])
    out = pairs.groupby("osm_way_id").agg(
        gl_infra_code=("code", "first"), gl_coverage=("coverage", "max"),
        gl_gids=("gid", lambda g: ",".join(str(int(x)) for x in sorted(set(g)))),
        gl_calm_zone=("calm_zone", "any")).reset_index()
    out["gl_coverage"] = out["gl_coverage"].clip(upper=1).round(3)
    return out


def osm_codes(streets: gpd.GeoDataFrame) -> pd.Series:
    tags = streets.rename(columns={"oneway_bicycle": "oneway:bicycle", "cycleway_both": "cycleway:both",
                                   "cycleway_left": "cycleway:left", "cycleway_right": "cycleway:right"})
    keys = ["highway", "maxspeed", "oneway", "oneway:bicycle", "cycleway", "cycleway:both", "cycleway:left",
            "cycleway:right"]
    return pd.Series([infra_from_osm_tags(row)[0] or UNKNOWN for row in tags[keys].to_dict(orient="records")],
                     index=streets.index)


def run(settings: Settings) -> dict:
    streets = osm_reference.load_streets(settings).to_crs(LAMBERT93)
    lanes = gpd.read_parquet(files.staging(settings, "lanes")).to_crs(LAMBERT93)
    built = lanes[lanes["is_built"] & lanes["infra_code"].notna()]

    matched = match(streets, built)
    matched = matched.merge(pd.DataFrame({"osm_way_id": streets["osm_way_id"], "osm_infra_code": osm_codes(streets)}),
                            on="osm_way_id", how="left")
    matched["sources_agree"] = matched["gl_infra_code"] == matched["osm_infra_code"]
    write_parquet(matched, files.staging(settings, "segment_lanes"))

    used = set(int(g) for gids in matched["gl_gids"] for g in gids.split(",")) if len(matched) else set()
    built_km = built.length.sum() / 1000
    matched_km = built[built["gid"].astype(int).isin(used)].length.sum() / 1000
    summary = {
        "streets": len(streets),
        "streets_with_lane": len(matched),
        "built_lanes": len(built),
        "built_lanes_matched": int(built["gid"].astype(int).isin(used).sum()),
        "built_km": round(float(built_km), 1),
        "matched_lane_km": round(float(matched_km), 1),
        "sources_agree_share": round(float(matched["sources_agree"].mean()), 3) if len(matched) else None,
        "by_infra_code": matched["gl_infra_code"].value_counts().to_dict(),
    }
    log.info("lanes matched: %s", summary)
    return summary
