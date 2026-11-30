"""Step 8 - write the final JSON document to Data/output/baac/.

``bike_crashes_grand_lyon_<year>.json`` groups the cyclist crashes by road (the
OpenStreetMap street name, see :mod:`bikeability.baac.street_matching`)::

    {
      "Accidents": {
        "Avenue du Point du Jour": [
          {"num_acc": "202500024511", "infra_code": "LANE", "date": "2025-06-26"},
          {"num_acc": "202500024732", "infra_code": "LANE", "date": "2025-11-18"}
        ],
        ...
      }
    }

One document per crash (``num_acc``), with the crash-level ``infra_code`` and the date.
The road name is the link with the warehouse (dim_segment.street_name, compared after
normalisation). Roads are sorted by name, crashes by date then num_acc. The file is
replaced atomically, so re-running the same year never duplicates entries. Every other
column stays available in the staging file 06_cyclists_infra.parquet.
"""

from __future__ import annotations

import logging

import pandas as pd

from bikeability.baac import files
from bikeability.config import Settings
from bikeability.io_utils import read_parquet, write_json
from bikeability.street_names import normalise

log = logging.getLogger(__name__)

ROOT_KEY = "Accidents"


def build_document(rows: pd.DataFrame) -> dict:
    """{"Accidents": {road name: [{num_acc, infra_code, date}, ...]}} from the cyclist rows."""
    crashes = rows.drop_duplicates("num_acc")
    if crashes["road_name"].isna().any():
        raise ValueError(f"crashes without road name: {crashes.loc[crashes['road_name'].isna(), 'num_acc'].tolist()}")
    # Alphabetical order of roads, ignoring case and accents ("Cours Émile Zola" among the "Cours E...").
    crashes = crashes.assign(_road_key=crashes["road_name"].map(normalise))
    crashes = crashes.sort_values(["_road_key", "road_name", "crash_date", "num_acc"])

    roads: dict[str, list[dict]] = {}
    for crash in crashes.itertuples(index=False):
        roads.setdefault(crash.road_name, []).append({
            "num_acc": str(crash.num_acc),
            "infra_code": crash.crash_infra_code,
            "date": crash.crash_date,
        })
    return {ROOT_KEY: roads}


def run(settings: Settings) -> dict:
    rows = read_parquet(files.cyclists_infra(settings))
    document = build_document(rows)
    path = write_json(document, files.output_json(settings))
    roads = document[ROOT_KEY]
    n_crashes = sum(len(entries) for entries in roads.values())
    log.info("Wrote %s crashes on %s roads to %s", n_crashes, len(roads), path)
    return {"json": str(path), "roads": len(roads), "crashes": n_crashes}
