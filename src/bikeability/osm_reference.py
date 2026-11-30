"""OpenStreetMap reference layers shared by every data-collection step.

The regional extract ``Data/Map/*.osm.pbf`` (Geofabrik, Rhône-Alpes) is the single
reference for street names and is never modified. It is read with GDAL's OSM driver
(through pyogrio) and two small derived layers are cached in
``Data/staging/osm/<extract>/``:

* ``grand_lyon_boundary.geojson`` - polygon of the Métropole de Lyon (OSM relation
  ``boundary=administrative``, ``admin_level=6``, ``ref:INSEE=69M``);
* ``streets.parquet`` - every bike-relevant ``highway`` way that touches the
  Métropole (GeoParquet, WGS84), with the tags useful for cycling.

The cache is reused while the .pbf file is unchanged (same name, size and mtime) and
rebuilt automatically otherwise, so re-running a pipeline is cheap and idempotent.
"""

from __future__ import annotations

import json
import logging
import re
from datetime import date, datetime, timezone
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pyogrio

from bikeability.config import (
    GRAND_LYON_ADMIN_LEVEL,
    GRAND_LYON_BBOX,
    GRAND_LYON_INSEE_REF,
    GRAND_LYON_NAME,
    LAMBERT93,
    WGS84,
    Settings,
)
from bikeability.io_utils import atomic_path

log = logging.getLogger(__name__)

# Bump when the extraction logic changes: every cached reference is then rebuilt.
REFERENCE_VERSION = 1

BOUNDARY_FILE = "grand_lyon_boundary.geojson"
STREETS_FILE = "streets.parquet"
META_FILE = "reference_meta.json"

# Tags kept on every street (OSM key -> column name).
STREET_TAGS = {
    "ref": "ref",
    "maxspeed": "maxspeed",
    "oneway": "oneway",
    "oneway:bicycle": "oneway_bicycle",
    "bicycle": "bicycle",
    "cycleway": "cycleway",
    "cycleway:both": "cycleway_both",
    "cycleway:left": "cycleway_left",
    "cycleway:right": "cycleway_right",
    "segregated": "segregated",
    "footway": "footway",
    "service": "service",
    "junction": "junction",
    "surface": "surface",
    "lit": "lit",
}

# Ways a cyclist can ride on. Motorways, steps, corridors, platforms, construction
# sites... are left out so that a crash is never snapped onto them.
BIKE_NETWORK_HIGHWAYS = frozenset(
    {
        "trunk", "trunk_link", "primary", "primary_link", "secondary", "secondary_link",
        "tertiary", "tertiary_link", "unclassified", "residential", "living_street",
        "service", "road", "busway", "pedestrian", "cycleway", "path", "track",
        "footway", "bridleway",
    }
)
# Service roads that are not streets (a crash on the street must not snap onto them).
EXCLUDED_SERVICE_VALUES = frozenset({"parking_aisle", "driveway", "drive-through", "emergency_access"})
# A footway is kept only when bicycles are explicitly allowed and it is not a sidewalk/crossing.
BICYCLE_ALLOWED_VALUES = frozenset({"yes", "designated", "permissive"})
EXCLUDED_FOOTWAY_VALUES = frozenset({"sidewalk", "crossing"})

# GDAL serialises the tags that are not promoted to columns as an hstore string:
# "key"=>"value","key2"=>"value2" (quotes and backslashes escaped with a backslash).
_HSTORE_PAIR = re.compile(r'"((?:[^"\\]|\\.)*)"=>"((?:[^"\\]|\\.)*)"')
_HSTORE_ESCAPE = re.compile(r"\\(.)")


def parse_other_tags(value: object) -> dict[str, str]:
    """Parse GDAL's ``other_tags`` hstore string into a dict."""
    if not isinstance(value, str) or not value:
        return {}
    return {
        _HSTORE_ESCAPE.sub(r"\1", key): _HSTORE_ESCAPE.sub(r"\1", val)
        for key, val in _HSTORE_PAIR.findall(value)
    }


# --------------------------------------------------------------------------- readers
def read_grand_lyon_boundary(pbf: Path) -> gpd.GeoDataFrame:
    """Polygon of the Métropole de Lyon read from the .osm.pbf (one row, WGS84)."""
    log.info("Reading administrative boundaries from %s (about 1-2 min)", pbf.name)
    areas = pyogrio.read_dataframe(
        pbf,
        layer="multipolygons",
        columns=["osm_id", "name", "admin_level", "boundary", "other_tags"],
        where=f"boundary = 'administrative' AND admin_level = '{GRAND_LYON_ADMIN_LEVEL}'",
        bbox=GRAND_LYON_BBOX,
    )
    insee = areas["other_tags"].map(lambda tags: parse_other_tags(tags).get("ref:INSEE"))
    boundary = areas[(insee == GRAND_LYON_INSEE_REF) | (areas["name"] == GRAND_LYON_NAME)]
    if boundary.empty:
        raise ValueError(f"'{GRAND_LYON_NAME}' boundary (ref:INSEE={GRAND_LYON_INSEE_REF}) not found in {pbf}")
    boundary = boundary.iloc[[0]][["osm_id", "name", "geometry"]].rename(columns={"osm_id": "osm_relation_id"})
    return boundary.set_crs(WGS84, allow_override=True).reset_index(drop=True)


def read_streets(pbf: Path, boundary: gpd.GeoDataFrame | None = None, margin_m: float = 100.0) -> gpd.GeoDataFrame:
    """Bike-relevant highway ways of the .osm.pbf (WGS84).

    When `boundary` is given, only ways within `margin_m` of it are kept, so that
    crashes on the border of the Métropole can still find their street.
    """
    log.info("Reading highway ways from %s (about 30 s)", pbf.name)
    ways = pyogrio.read_dataframe(
        pbf,
        layer="lines",
        columns=["osm_id", "name", "highway", "other_tags"],
        where="highway IS NOT NULL",
        bbox=GRAND_LYON_BBOX,
    )
    ways = ways.set_crs(WGS84, allow_override=True)
    tags = ways["other_tags"].map(parse_other_tags)
    for key, column in STREET_TAGS.items():
        ways[column] = tags.map(lambda t, k=key: t.get(k))
    ways = ways.drop(columns="other_tags")
    ways = ways[_is_bike_network(ways)].copy()

    if boundary is not None:
        area = boundary.to_crs(LAMBERT93).geometry.buffer(margin_m).to_crs(WGS84).union_all()
        ways = ways.iloc[ways.sindex.query(area, predicate="intersects")].copy()

    ways["osm_way_id"] = pd.to_numeric(ways["osm_id"], errors="coerce").astype("Int64")
    ways["length_m"] = ways.to_crs(LAMBERT93).length.round(1)
    columns = ["osm_way_id", "name", "highway", *STREET_TAGS.values(), "length_m", "geometry"]
    return ways[columns].sort_values("osm_way_id").reset_index(drop=True)


def _is_bike_network(ways: pd.DataFrame) -> pd.Series:
    """Boolean mask of the ways a crash can be attached to (see constants above)."""
    highway = ways["highway"]
    keep = highway.isin(BIKE_NETWORK_HIGHWAYS) & ways["bicycle"].ne("no")
    keep &= ~(highway.eq("service") & ways["service"].isin(EXCLUDED_SERVICE_VALUES))
    footway_ok = ways["bicycle"].isin(BICYCLE_ALLOWED_VALUES) & ~ways["footway"].isin(EXCLUDED_FOOTWAY_VALUES)
    keep &= ~(highway.eq("footway") & ~footway_ok)
    return keep


_SNAPSHOT_IN_NAME = re.compile(r"-(\d{6})\.osm\.pbf$")


def snapshot_date(pbf: Path) -> date:
    """Date of the OSM extract: from a Geofabrik name ("rhone-alpes-261102.osm.pbf" ->
    2026-11-02), else the file modification date."""
    match = _SNAPSHOT_IN_NAME.search(pbf.name)
    if match:
        return datetime.strptime(match.group(1), "%y%m%d").date()
    return datetime.fromtimestamp(pbf.stat().st_mtime, tz=timezone.utc).date()


# --------------------------------------------------------------------------- cache
def _pbf_fingerprint(pbf: Path) -> dict:
    stat = pbf.stat()
    return {"pbf": pbf.name, "size": stat.st_size, "mtime": int(stat.st_mtime), "version": REFERENCE_VERSION}


def _cache_is_valid(folder: Path, pbf: Path) -> bool:
    meta_path = folder / META_FILE
    if not all((folder / name).is_file() for name in (BOUNDARY_FILE, STREETS_FILE, META_FILE)):
        return False
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    return meta.get("fingerprint") == _pbf_fingerprint(pbf)


def build_reference(settings: Settings) -> dict:
    """Create (or reuse) the cached boundary and street layers. Returns a summary."""
    pbf = settings.osm_pbf
    folder = settings.osm_reference_dir
    if not settings.force_osm_rebuild and _cache_is_valid(folder, pbf):
        meta = json.loads((folder / META_FILE).read_text(encoding="utf-8"))
        log.info("OSM reference up to date for %s (%s streets), nothing to do", pbf.name, meta["streets"])
        return {**meta, "rebuilt": False}

    folder.mkdir(parents=True, exist_ok=True)
    boundary = read_grand_lyon_boundary(pbf)
    streets = read_streets(pbf, boundary)

    with atomic_path(folder / BOUNDARY_FILE) as tmp:
        boundary.to_file(tmp, driver="GeoJSON")
    with atomic_path(folder / STREETS_FILE) as tmp:
        streets.to_parquet(tmp, index=False)

    meta = {
        "fingerprint": _pbf_fingerprint(pbf),
        "built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "boundary_relation_id": str(boundary.loc[0, "osm_relation_id"]),
        "boundary_area_km2": round(float(boundary.to_crs(LAMBERT93).area.iloc[0]) / 1e6, 1),
        "streets": len(streets),
        "named_streets": int(streets["name"].notna().sum()),
        "highway_counts": {str(k): int(v) for k, v in streets["highway"].value_counts().items()},
    }
    with atomic_path(folder / META_FILE) as tmp:
        tmp.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    log.info("OSM reference built: %s streets, Métropole %s km²", meta["streets"], meta["boundary_area_km2"])
    return {**meta, "rebuilt": True}


def load_boundary(settings: Settings) -> gpd.GeoDataFrame:
    """Métropole de Lyon polygon (WGS84), building the cache if needed."""
    build_reference(settings)
    return gpd.read_file(settings.osm_reference_dir / BOUNDARY_FILE).set_crs(WGS84, allow_override=True)


def load_streets(settings: Settings) -> gpd.GeoDataFrame:
    """Street ways of the Métropole (WGS84), building the cache if needed."""
    build_reference(settings)
    return gpd.read_parquet(settings.osm_reference_dir / STREETS_FILE)
