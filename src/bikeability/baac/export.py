"""Step 8 - write the final JSON document to Data/output/baac/.

``bike_crashes_grand_lyon_<year>.json`` groups the cyclist crashes by road (the
OpenStreetMap street name, see :mod:`bikeability.baac.street_matching`)::

    {
      "Accidents": {
        "Avenue du Point du Jour": [
          {"osm_way_id": [1823140, 242393319, 242393725, 673978063, 803758650, 1572184565, 1572184566]},
          {"num_acc": "202500024511", "osm_way_id": 1823140, "infra_code": "LANE", "date": "2025-06-26"},
          {"num_acc": "202500024732", "osm_way_id": 803758650, "infra_code": "LANE", "date": "2025-11-18"}
        ],
        ...
      }
    }

A road is made of several OSM ways. The first document of each road lists them all
(``osm_way_id``, sorted): every way of the street layer carrying that name, plus the
ways the road's crashes are attached to (an unnamed cycle track or slip road along the
street). The same name in two communes is one road, so the list covers both.

Then one document per crash (``num_acc``), with the way it is attached to
(``osm_way_id``, null if unmatched), the crash-level ``infra_code`` and the date.
Roads are sorted by name, crashes by date then num_acc. The file is replaced
atomically, so re-running the same year never duplicates entries. Every other
column stays available in the staging file 06_cyclists_infra.parquet.
"""

from __future__ import annotations

import logging

import pandas as pd

from bikeability import osm_reference
from bikeability.baac import files
from bikeability.config import Settings
from bikeability.io_utils import read_parquet, write_json
from bikeability.street_names import normalise

log = logging.getLogger(__name__)

ROOT_KEY = "Accidents"
WAYS_KEY = "osm_way_id"


def road_ways(crashes: pd.DataFrame, streets: pd.DataFrame) -> dict[str, list[int]]:
    """Sorted OSM way ids of each road: ways named like the road + ways of its crashes."""
    named = streets.loc[streets["name"].isin(crashes["road_name"]), ["name", "osm_way_id"]]
    named = named.rename(columns={"name": "road_name"})
    of_crashes = crashes.loc[crashes["osm_way_id"].notna(), ["road_name", "osm_way_id"]]
    ways = pd.concat([named, of_crashes], ignore_index=True).astype({"osm_way_id": "int64"})
    return {road: sorted(set(group)) for road, group in ways.groupby("road_name")["osm_way_id"]}


def build_document(rows: pd.DataFrame, streets: pd.DataFrame) -> dict:
    """{"Accidents": {road: [{osm_way_id: [ways]}, {num_acc, osm_way_id, infra_code, date}, ...]}}."""
    crashes = rows.drop_duplicates("num_acc")
    if crashes["road_name"].isna().any():
        raise ValueError(f"crashes without road name: {crashes.loc[crashes['road_name'].isna(), 'num_acc'].tolist()}")
    ways = road_ways(crashes, streets)
    # Alphabetical order of roads, ignoring case and accents ("Cours Émile Zola" among the "Cours E...").
    crashes = crashes.assign(_road_key=crashes["road_name"].map(normalise))
    crashes = crashes.sort_values(["_road_key", "road_name", "crash_date", "num_acc"])

    roads: dict[str, list[dict]] = {}
    for crash in crashes.itertuples(index=False):
        entries = roads.setdefault(crash.road_name, [{WAYS_KEY: ways.get(crash.road_name, [])}])
        entries.append({
            "num_acc": str(crash.num_acc),
            "osm_way_id": None if pd.isna(crash.osm_way_id) else int(crash.osm_way_id),
            "infra_code": crash.crash_infra_code,
            "date": crash.crash_date,
        })
    return {ROOT_KEY: roads}


def run(settings: Settings) -> dict:
    rows = read_parquet(files.cyclists_infra(settings))
    streets = osm_reference.load_streets(settings)[["osm_way_id", "name"]]
    document = build_document(rows, streets)
    path = write_json(document, files.output_json(settings))
    roads = document[ROOT_KEY]
    n_crashes = sum(len(entries) - 1 for entries in roads.values())
    n_ways = sum(len(entries[0][WAYS_KEY]) for entries in roads.values())
    log.info("Wrote %s crashes on %s roads (%s OSM ways) to %s", n_crashes, len(roads), n_ways, path)
    return {"json": str(path), "roads": len(roads), "crashes": n_crashes, "road_osm_ways": n_ways}
