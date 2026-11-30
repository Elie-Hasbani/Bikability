"""Step 5 - attach every crash to an OpenStreetMap street.

Distances are computed in Lambert-93 (metres). Two things are produced per crash.

1. The OSM **segment** (``osm_way_id``), used later to count crashes per segment:

   * not at an intersection (``int == 1``): the nearest way within
     ``max_snap_distance_m``. If that way carries another street name than the
     crash address while a way named like the address lies within the intersection
     radius, the named one is taken instead (``nearest_name_corrected``);
   * at an intersection (``int != 1``): every way within a circle of
     ``intersection_radius_m`` (15 m) is a candidate and the one whose name is the
     most similar to the address wins (``intersection_name``). Without a convincing
     name, the nearest way of the circle is taken (``intersection_nearest``), then
     the nearest one within ``max_snap_distance_m`` (``nearest_fallback``).

2. The **road name** (``road_name``). OSM names are the normalised reference, so the
   name always comes from the .osm.pbf when possible (``road_name_source``):

   ``osm_matched_way``     the name of the segment itself;
   ``osm_address_street``  the segment has no name (cycle track, slip road...): the OSM
                           way named like the crash address within ``name_search_radius_m``;
   ``osm_nearest_street``  else the nearest named OSM street (not a service road)
                           within ``max_snap_distance_m``;
   ``baac_adr`` / ``baac_voie``  only when no OSM name can be found: the BAAC address
                           (house number removed), else the road name of ``lieux``.

The address of a crash is ``adr``; when it is empty, the road names of the ``lieux``
table (``voies_baac``) are used instead.
"""

from __future__ import annotations

import logging
import re

import geopandas as gpd
import numpy as np
import pandas as pd
import shapely

from bikeability import osm_reference
from bikeability.baac import files
from bikeability.config import LAMBERT93, WGS84, Settings
from bikeability.io_utils import read_parquet, write_parquet
from bikeability.street_names import best_similarity, is_missing, parse_street_name

log = logging.getLogger(__name__)

CYCLEWAY_KEYS = {"cycleway": "cycleway", "cycleway_both": "cycleway:both",
                 "cycleway_left": "cycleway:left", "cycleway_right": "cycleway:right"}
MATCH_COLUMNS = ["osm_way_id", "osm_highway", "osm_ref", "osm_maxspeed", "osm_cycleway", "osm_bicycle",
                 "osm_oneway", "osm_oneway_bicycle", "match_method", "match_distance_m",
                 "road_name", "road_name_source", "name_similarity", "n_ways_within_radius",
                 "streets_within_radius"]
# Named ways that are not streets (parking entrances, driveways...): never used as road name fallback.
NOT_A_STREET_HIGHWAYS = frozenset({"service"})

_HOUSE_NUMBER_PREFIX = re.compile(r"^\s*\d+\s*(?:bis|ter|quater|[a-z])?\b[\s,]*", re.IGNORECASE)


def _reference_names(adr: object, voies_baac: object) -> list[str]:
    """Street labels describing the crash: the address, else the lieux road names."""
    if not is_missing(adr) and parse_street_name(str(adr)) is not None:
        return [str(adr)]
    if isinstance(voies_baac, str):
        return [v for v in voies_baac.split(" | ") if parse_street_name(v) is not None]
    return []


def baac_road_name(adr: object, voies_baac: object) -> tuple[str | None, str | None]:
    """Last-resort road name taken from BAAC: the address without house number, else
    the first lieux road name."""
    if not is_missing(adr):
        name = " ".join(_HOUSE_NUMBER_PREFIX.sub("", str(adr)).split())
        if name:
            return name, "baac_adr"
    if isinstance(voies_baac, str):
        for voie in voies_baac.split(" | "):
            if not is_missing(voie):
                return " ".join(voie.split()), "baac_voie"
    return None, None


def _cycleway_summary(way: pd.Series) -> str | None:
    tags = [f"{key}={way[col]}" for col, key in CYCLEWAY_KEYS.items() if isinstance(way.get(col), str)]
    return ";".join(tags) or None


def _by_name_then_distance(candidates: pd.DataFrame) -> pd.DataFrame:
    return candidates.sort_values(["name_score", "distance_m"], ascending=[False, True])


def _choose_segment(candidates: pd.DataFrame, at_intersection: bool, has_reference: bool,
                    radius_m: float, threshold: float) -> tuple[pd.Series, str]:
    """Pick the segment of one crash among its candidates (sorted by distance)."""
    in_circle = candidates[candidates["distance_m"] <= radius_m]
    named_like_address = _by_name_then_distance(in_circle[in_circle["name_score"] >= threshold])
    nearest = candidates.iloc[0]

    if at_intersection:
        if not named_like_address.empty:
            return named_like_address.iloc[0], "intersection_name"
        if not in_circle.empty:
            return in_circle.iloc[0], "intersection_nearest"
        return nearest, "nearest_fallback"

    # Not at an intersection: nearest way, unless it is another named street than the address.
    if has_reference and nearest["has_name"] and nearest["name_score"] < threshold and not named_like_address.empty:
        return named_like_address.iloc[0], "nearest_name_corrected"
    return nearest, "nearest"


def _choose_osm_name(chosen: pd.Series | None, candidates: pd.DataFrame, has_reference: bool,
                     threshold: float, max_distance_m: float) -> tuple[pd.Series | None, str | None]:
    """OSM way giving the road name of one crash, and why (None when OSM has no answer)."""
    if chosen is not None and chosen["has_name"]:
        return chosen, "osm_matched_way"
    named = candidates[candidates["has_name"]]
    if has_reference:
        like_address = _by_name_then_distance(named[named["name_score"] >= threshold])
        if not like_address.empty:
            return like_address.iloc[0], "osm_address_street"
    streets = named[(named["distance_m"] <= max_distance_m) & named["is_street"]]
    if not streets.empty:
        return streets.iloc[0], "osm_nearest_street"
    return None, None


def match_crashes(crashes: pd.DataFrame, streets: gpd.GeoDataFrame, *, radius_m: float,
                  max_distance_m: float, name_search_radius_m: float, threshold: float) -> pd.DataFrame:
    """Match crashes (num_acc, lat, lon, int, adr, voies_baac) to street ways.

    Returns one row per crash with the chosen segment, the road name and how they were chosen.
    """
    crashes = crashes.reset_index(drop=True)
    points = gpd.GeoSeries(gpd.points_from_xy(crashes["lon"], crashes["lat"]), crs=WGS84).to_crs(LAMBERT93)
    ways = streets.to_crs(LAMBERT93).reset_index(drop=True)
    snap_distance = max(radius_m, max_distance_m)

    # Candidate (crash, way) pairs within the largest search distance.
    search = max(snap_distance, name_search_radius_m)
    crash_idx, way_idx = ways.sindex.query(points, predicate="dwithin", distance=search)
    pairs = pd.DataFrame({"crash": crash_idx, "way": way_idx})
    pairs["distance_m"] = shapely.distance(points.to_numpy()[crash_idx], ways.geometry.to_numpy()[way_idx])
    pairs["has_name"] = ways["name"].notna().to_numpy()[way_idx]
    pairs["is_street"] = ~ways["highway"].isin(NOT_A_STREET_HIGHWAYS).to_numpy()[way_idx]
    references = [_reference_names(a, v) for a, v in zip(crashes["adr"], crashes["voies_baac"], strict=True)]
    pairs["name_score"] = [
        best_similarity(references[c], (ways.at[w, "name"], ways.at[w, "ref"]))
        for c, w in zip(pairs["crash"], pairs["way"], strict=True)
    ]
    pairs = pairs.sort_values(["crash", "distance_m"])
    by_crash = {crash: group for crash, group in pairs.groupby("crash", sort=False)}
    no_candidate = pairs.iloc[0:0]

    results = []
    for crash in range(len(crashes)):
        candidates = by_crash.get(crash, no_candidate)
        snap = candidates[candidates["distance_m"] <= snap_distance]
        int_code = crashes.at[crash, "int"]
        at_intersection = pd.isna(int_code) or int(int_code) != 1  # "int" not filled in -> intersection rule
        has_reference = bool(references[crash])

        chosen, method = (None, "unmatched") if snap.empty else _choose_segment(
            snap, at_intersection, has_reference, radius_m, threshold)
        name_way, name_source = _choose_osm_name(chosen, candidates, has_reference, threshold, max_distance_m)
        if name_way is not None:
            road_name = ways.at[int(name_way["way"]), "name"]
            score = float(name_way["name_score"]) if has_reference else np.nan
        else:
            road_name, name_source = baac_road_name(crashes.at[crash, "adr"], crashes.at[crash, "voies_baac"])
            score = np.nan

        in_circle = snap[snap["distance_m"] <= radius_m]
        results.append({
            "way": None if chosen is None else int(chosen["way"]),
            "match_method": method,
            "match_distance_m": np.nan if chosen is None else round(float(chosen["distance_m"]), 1),
            "road_name": road_name,
            "road_name_source": name_source,
            "name_similarity": score,
            "n_ways_within_radius": len(in_circle),
            "streets_within_radius": " | ".join(dict.fromkeys(ways.loc[in_circle["way"], "name"].dropna())) or None,
        })

    out = pd.concat([crashes[["num_acc"]], pd.DataFrame(results)], axis=1)
    matched = out["way"].notna()
    chosen_ways = ways.loc[out.loc[matched, "way"].astype(int)].set_index(out.index[matched])
    out["osm_way_id"] = chosen_ways["osm_way_id"].reindex(out.index).astype("Int64")
    for column, source in [("osm_highway", "highway"), ("osm_ref", "ref"), ("osm_maxspeed", "maxspeed"),
                           ("osm_bicycle", "bicycle"), ("osm_oneway", "oneway"),
                           ("osm_oneway_bicycle", "oneway_bicycle")]:
        out[column] = chosen_ways[source].reindex(out.index)
    out["osm_cycleway"] = pd.Series([_cycleway_summary(w) for _, w in chosen_ways.iterrows()],
                                    index=chosen_ways.index, dtype="object").reindex(out.index)
    out["n_ways_within_radius"] = out["n_ways_within_radius"].astype("Int64")
    return out[["num_acc", *MATCH_COLUMNS]]


def run(settings: Settings) -> dict:
    """Match the crashes of the merged table and add the OSM columns."""
    rows = read_parquet(files.cyclists(settings))
    crashes = rows.drop_duplicates("num_acc")[["num_acc", "lat", "lon", "int", "adr", "voies_baac"]]
    streets = osm_reference.load_streets(settings)

    matches = match_crashes(
        crashes, streets,
        radius_m=settings.intersection_radius_m,
        max_distance_m=settings.max_snap_distance_m,
        name_search_radius_m=settings.name_search_radius_m,
        threshold=settings.name_match_threshold,
    )
    rows = rows.drop(columns=[c for c in MATCH_COLUMNS if c in rows.columns])
    rows = rows.merge(matches, on="num_acc", how="left")
    write_parquet(rows, files.cyclists_matched(settings))

    matched = matches["osm_way_id"].notna()
    compared = matches["name_similarity"].notna()
    summary = {
        "crashes": len(matches),
        "matched": int(matched.sum()),
        "match_rate": round(float(matched.mean()), 4) if len(matches) else 0.0,
        "methods": {str(k): int(v) for k, v in matches["match_method"].value_counts().items()},
        "road_name_source": {str(k): int(v) for k, v in
                             matches["road_name_source"].value_counts(dropna=False).items()},
        "name_agreement_rate": round(float((matches.loc[compared, "name_similarity"]
                                            >= settings.name_match_threshold).mean()), 4) if compared.any() else None,
        "median_distance_m": round(float(matches["match_distance_m"].median()), 1) if matched.any() else None,
    }
    log.info("Street matching: %s", summary)
    return summary
