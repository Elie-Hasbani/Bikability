import json
import os
import shutil
import sys
from pathlib import Path

import geopandas as gpd
import pytest
from shapely.geometry import box

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
DATA = Path(__file__).parent / "data"

from bikeability import osm_reference  # noqa: E402
from bikeability.config import LAMBERT93, WGS84, Settings  # noqa: E402

PBF = "test-261101.osm.pbf"


def make_streets() -> gpd.GeoDataFrame:
    raw = gpd.read_file(DATA / "osm_streets.geojson").set_crs(WGS84, allow_override=True)
    tags = raw["tags"].map(lambda t: t if isinstance(t, dict) else json.loads(t or "{}"))
    streets = gpd.GeoDataFrame({
        "osm_way_id": raw["osm_way_id"].astype("Int64"),
        "name": raw["name"],
        "highway": raw["highway"],
    }, geometry=raw.geometry, crs=WGS84)
    for key, column in osm_reference.STREET_TAGS.items():
        streets[column] = tags.map(lambda t, k=key: t.get(k))
    streets["maxspeed"] = raw["maxspeed_kmh"].map(lambda v: None if v != v or v is None else str(int(v)))
    streets["oneway"] = raw["oneway"].map({True: "yes", False: None})
    streets["surface"] = raw["surface"]
    streets["lit"] = raw["lit"].map({True: "yes", False: "no"})
    streets["length_m"] = streets.to_crs(LAMBERT93).length.round(1)
    columns = ["osm_way_id", "name", "highway", *osm_reference.STREET_TAGS.values(), "length_m", "geometry"]
    return streets[columns].drop_duplicates("osm_way_id").reset_index(drop=True)


@pytest.fixture
def data_dir(tmp_path) -> Path:
    """A Data folder with a ready OSM reference cache and the raw source files of tests/data."""
    data = tmp_path / "Data"
    pbf = data / "Map" / PBF
    pbf.parent.mkdir(parents=True)
    pbf.write_bytes(b"test")
    cache = data / "staging" / "osm" / PBF.removesuffix(".osm.pbf")
    cache.mkdir(parents=True)
    streets = make_streets()
    streets.to_parquet(cache / osm_reference.STREETS_FILE, index=False)
    gpd.GeoDataFrame({"osm_relation_id": ["1"], "name": ["Métropole de Lyon"]},
                     geometry=[box(*streets.total_bounds).buffer(0.01)], crs=WGS84).to_file(
        cache / osm_reference.BOUNDARY_FILE, driver="GeoJSON")
    (cache / osm_reference.META_FILE).write_text(json.dumps(
        {"fingerprint": osm_reference._pbf_fingerprint(pbf), "streets": len(streets)}), encoding="utf-8")

    lanes = data / "GrandLyon" / "lanes" / "lanes_2026-11-15.geojson"
    lanes.parent.mkdir(parents=True)
    shutil.copy(DATA / "grandlyon_lanes.geojson", lanes)
    (data / "Velov" / "status").mkdir(parents=True)
    (data / "Velov" / "stations").mkdir(parents=True)
    for day in ("2026-11-14", "2026-11-15"):
        shutil.copy(DATA / f"{day}.jsonl", data / "Velov" / "status" / f"{day}.jsonl")
    shutil.copy(DATA / "velov_stations.json", data / "Velov" / "stations" / "stations_2026-11-15.json")
    return data


@pytest.fixture
def settings(data_dir) -> Settings:
    # mongo_uri="": the polls are read from the JSONL sample files, even inside the stack
    return Settings.from_env(data_dir=str(data_dir), year=2025, osm_pbf_file=PBF, mongo_uri="")


@pytest.fixture
def dwh():
    """Warehouse for the end-to-end test: DWH_* variables pointing at a scratch database."""
    if not os.environ.get("TEST_DWH"):
        pytest.skip("set TEST_DWH=1 and the DWH_* variables to run the warehouse test")
    from bikeability.warehouse.db import WarehouseSettings
    return WarehouseSettings.from_env()
