"""dim_segment - OSM street segments of the Métropole de Lyon, slowly changing (type 2).

Source: the street layer extracted from the .osm.pbf (bikeability.osm_reference),
one segment per OSM way. The extract date (from the file name) is the snapshot date.

Tracked attributes (type 2, a change creates a new version): street_name,
highway_class, ref, surface, maxspeed, lit, oneway, cycleway, bicycle, osm_infra_code.
Geometry and length are overwritten on the current version (type 1).

Load of a snapshot S, in one transaction:

1. current versions whose tracked attributes changed are closed (valid_to = S - 1);
2. current versions whose way is no longer in the extract are closed the same way;
3. a new version (valid_from = S, valid_to = 9999-12-31) is inserted for new and changed ways.

The very first load uses valid_from = 1900-01-01 ("valid since before our first
snapshot") so that older facts (e.g. 2025 crashes) find their segment. Re-loading the
same snapshot changes nothing; an older snapshot than the latest loaded is refused.
"""

from __future__ import annotations

import hashlib
import logging
from datetime import date

import geopandas as gpd
import pandas as pd
import shapely

from bikeability import osm_reference
from bikeability.config import Settings
from bikeability.infrastructure import UNKNOWN, infra_from_osm_tags, parse_maxspeed
from bikeability.warehouse.db import WarehouseSettings, connect, copy_dataframe

log = logging.getLogger(__name__)

FIRST_VALID_FROM = date(1900, 1, 1)
TRACKED_COLUMNS = ["street_name", "highway_class", "ref", "surface", "maxspeed", "lit", "oneway", "cycleway",
                   "bicycle", "osm_infra_code"]
TYPE1_COLUMNS = ["length_m", "geom_wkt"]
STAGING_COLUMNS = ["osm_way_id", *TRACKED_COLUMNS, *TYPE1_COLUMNS, "row_hash"]

CYCLEWAY_TAGS = {"cycleway": "cycleway", "cycleway_both": "cycleway:both",
                 "cycleway_left": "cycleway:left", "cycleway_right": "cycleway:right"}
ONEWAY_TRUE = {"yes", "1", "-1", "true"}
ONEWAY_FALSE = {"no", "0", "false"}
ROUNDABOUTS = {"roundabout", "circular"}


def _lit(value: object) -> bool | None:
    if not isinstance(value, str):
        return None
    return value != "no"  # yes, 24/7, automatic, limited... -> lit


def _oneway(value: object, junction: object) -> bool | None:
    if isinstance(value, str):
        return True if value in ONEWAY_TRUE else False if value in ONEWAY_FALSE else None  # alternating...
    return junction in ROUNDABOUTS  # untagged: one-way only on roundabouts


def _row_hash(values: tuple) -> str:
    text = "\x1f".join("" if v is None or v is pd.NA or v != v else str(v) for v in values)
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def build_segments(streets: gpd.GeoDataFrame) -> pd.DataFrame:
    """Rows of dim_segment (without validity columns) from the OSM street layer."""
    cycleway_cols = list(CYCLEWAY_TAGS)
    out = pd.DataFrame({
        "osm_way_id": streets["osm_way_id"].astype("Int64"),
        "street_name": streets["name"],
        "highway_class": streets["highway"],
        "ref": streets["ref"],
        "surface": streets["surface"],
        "maxspeed": streets["maxspeed"].map(parse_maxspeed).astype("Int64"),
        "lit": streets["lit"].map(_lit).astype("boolean"),
        "oneway": pd.Series([_oneway(o, j) for o, j in zip(streets["oneway"], streets["junction"], strict=True)],
                            dtype="boolean", index=streets.index),
        "cycleway": [";".join(f"{CYCLEWAY_TAGS[c]}={row[c]}" for c in cycleway_cols if isinstance(row[c], str))
                     or None for _, row in streets[cycleway_cols].iterrows()],
        "bicycle": streets["bicycle"],
        "length_m": streets["length_m"].round(1),
        "geom_wkt": shapely.to_wkt(streets.geometry.to_numpy(), rounding_precision=7),
    })
    tags = streets.rename(columns={"oneway_bicycle": "oneway:bicycle", **CYCLEWAY_TAGS})  # OSM tag names
    out["osm_infra_code"] = [
        infra_from_osm_tags(row)[0] or UNKNOWN
        for row in tags[["highway", "maxspeed", "oneway", "oneway:bicycle", *CYCLEWAY_TAGS.values()]]
        .to_dict(orient="records")
    ]
    tracked = out[TRACKED_COLUMNS].astype(object).where(out[TRACKED_COLUMNS].notna(), None)
    out["row_hash"] = [_row_hash(tuple(values)) for values in tracked.itertuples(index=False)]
    return out[STAGING_COLUMNS]


def load(settings: Settings, dwh: WarehouseSettings) -> dict:
    pbf = settings.osm_pbf
    snapshot = osm_reference.snapshot_date(pbf)
    segments = build_segments(osm_reference.load_streets(settings))
    params = {"snapshot": snapshot}

    with connect(dwh) as conn, conn.cursor() as cur:
        cur.execute("SELECT max(osm_snapshot), count(*) FROM dim_segment")
        latest, existing = cur.fetchone()
        if latest is not None and latest > snapshot:
            raise ValueError(f"{pbf.name} ({snapshot}) is older than the latest snapshot loaded ({latest})")
        params["valid_from"] = FIRST_VALID_FROM if existing == 0 else snapshot

        cur.execute("""CREATE TEMP TABLE stg_segment ON COMMIT DROP AS
                       SELECT osm_way_id, street_name, highway_class, ref, surface, maxspeed, lit, oneway,
                              cycleway, bicycle, osm_infra_code, length_m, geom_wkt, row_hash
                       FROM dim_segment WITH NO DATA""")
        copy_dataframe(cur, segments, "stg_segment")
        cur.execute("CREATE INDEX ON stg_segment (osm_way_id)")

        # Type 1: geometry / length of unchanged current versions.
        cur.execute("""UPDATE dim_segment d SET geom_wkt = s.geom_wkt, length_m = s.length_m
                       FROM stg_segment s
                       WHERE d.is_current AND d.osm_way_id = s.osm_way_id AND d.row_hash = s.row_hash
                         AND (d.geom_wkt <> s.geom_wkt OR d.length_m <> s.length_m)""")
        geometry_updated = cur.rowcount

        # Type 2: close the current versions that changed or disappeared.
        close = "valid_to = GREATEST(d.valid_from, %(snapshot)s::date - 1), is_current = false"
        cur.execute(f"""UPDATE dim_segment d SET {close}
                        FROM stg_segment s
                        WHERE d.is_current AND d.osm_way_id = s.osm_way_id AND d.row_hash <> s.row_hash""",
                    params)
        changed = cur.rowcount
        cur.execute(f"""UPDATE dim_segment d SET {close}
                        WHERE d.is_current
                          AND NOT EXISTS (SELECT 1 FROM stg_segment s WHERE s.osm_way_id = d.osm_way_id)""",
                    params)
        removed = cur.rowcount

        # New versions for new and changed ways.
        columns = ", ".join(STAGING_COLUMNS)
        cur.execute(f"""INSERT INTO dim_segment ({columns}, osm_snapshot, valid_from)
                        SELECT {", ".join("s." + c for c in STAGING_COLUMNS)}, %(snapshot)s, %(valid_from)s
                        FROM stg_segment s
                        WHERE NOT EXISTS (SELECT 1 FROM dim_segment d
                                          WHERE d.is_current AND d.osm_way_id = s.osm_way_id)""", params)
        inserted = cur.rowcount

        cur.execute("SELECT count(*) FILTER (WHERE is_current), count(*), "
                    "count(*) FILTER (WHERE is_current AND street_name IS NOT NULL) FROM dim_segment")
        current, versions, named = cur.fetchone()

    summary = {"osm_extract": pbf.name, "snapshot": str(snapshot), "staged": len(segments),
               "inserted_versions": inserted, "closed_changed": changed, "closed_removed": removed,
               "geometry_updated": geometry_updated, "current_segments": current,
               "named_current_segments": named, "total_versions": versions}
    log.info("dim_segment: %s", summary)
    return summary
