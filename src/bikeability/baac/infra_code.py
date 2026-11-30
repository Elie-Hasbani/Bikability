"""Step 6 - infrastructure on which each crash happened (``infra_code``).

BAAC rules, evaluated in this order on the lieux row of the crash street and on the
manoeuvre of the bike (first rule that applies wins):

==  =====================================  ===============================================
1   situ = 5 (sur piste cyclable)          LANE if vosp = 2 (bande cyclable), else TRACK
2   manv = 7 / 8 (dans le couloir bus)     BUS_LANE
3   manv = 5 (contresens) and circ = 1     CONTRAFLOW
4   infra = 6 (zone piétonne)              SHARED_PATH
5   vosp = 1 / 2 / 3                       TRACK / LANE / BUS_LANE (reserved lane on the street)
6   vosp = 0 (no reserved lane)            CALM_STREET if vma <= 30, MIXED_TRAFFIC if vma > 30
==  =====================================  ===============================================

When BAAC is not conclusive (vosp not filled in, or no speed limit), the tags of the
matched OSM way are used (``infra_source = OSM``) unless the fallback is disabled;
otherwise ``infra_code = N/A``. ``infra_rule`` records the rule that fired.
"""

from __future__ import annotations

import logging
from typing import Any

import pandas as pd

from bikeability.baac import files
from bikeability.config import Settings
from bikeability.infrastructure import INFRA_TYPES, UNKNOWN, infra_from_osm_tags
from bikeability.io_utils import read_parquet, write_parquet

log = logging.getLogger(__name__)

MAX_PLAUSIBLE_VMA = 130


def _code(value: Any) -> int | None:
    """BAAC code as int, None when missing."""
    return None if pd.isna(value) else int(value)


def infra_from_baac(situ: Any, vosp: Any, infra: Any, vma: Any, circ: Any, manv: Any) -> tuple[str | None, str]:
    """infra_code from BAAC fields (None when they are not conclusive) and the rule used."""
    situ, vosp, infra, vma, circ, manv = map(_code, (situ, vosp, infra, vma, circ, manv))

    if situ == 5:
        return ("LANE", "situ=5 & vosp=2") if vosp == 2 else ("TRACK", "situ=5 (sur piste cyclable)")
    if manv in (7, 8):
        return "BUS_LANE", f"manv={manv} (couloir bus)"
    if circ == 1 and manv == 5:
        return "CONTRAFLOW", "manv=5 & circ=1 (contresens)"
    if infra == 6:
        return "SHARED_PATH", "infra=6 (zone piétonne)"
    if vosp == 1:
        return "TRACK", "vosp=1 (piste cyclable)"
    if vosp == 2:
        return "LANE", "vosp=2 (bande cyclable)"
    if vosp == 3:
        return "BUS_LANE", "vosp=3 (voie réservée)"
    if vosp == 0:
        if vma is not None and 0 < vma <= 30:
            return "CALM_STREET", f"vosp=0 & vma={vma}"
        if vma is not None and 30 < vma <= MAX_PLAUSIBLE_VMA:
            return "MIXED_TRAFFIC", f"vosp=0 & vma={vma}"
        return None, "vosp=0 but vma unknown"
    return None, "vosp not filled in"


def _osm_tags(row: pd.Series) -> dict[str, Any]:
    """OSM tags of the matched way, from the osm_* columns."""
    tags = {
        "highway": row.get("osm_highway"),
        "maxspeed": row.get("osm_maxspeed"),
        "oneway": row.get("osm_oneway"),
        "oneway:bicycle": row.get("osm_oneway_bicycle"),
    }
    if isinstance(row.get("osm_cycleway"), str):
        tags.update(item.split("=", 1) for item in row["osm_cycleway"].split(";") if "=" in item)
    return tags


def classify(row: pd.Series, use_osm_fallback: bool = True) -> tuple[str, str, str]:
    """(infra_code, infra_source, infra_rule) of one cyclist row."""
    code, rule = infra_from_baac(row["situ"], row["vosp"], row["infra"], row["vma"], row["circ"], row["manv"])
    if code is not None:
        return code, "BAAC", rule
    if use_osm_fallback and pd.notna(row.get("osm_way_id")):
        osm_code, osm_rule = infra_from_osm_tags(_osm_tags(row))
        if osm_code is not None:
            return osm_code, "OSM", f"{osm_rule} (BAAC: {rule})"
        rule = f"{rule}; {osm_rule}"
    return UNKNOWN, UNKNOWN, rule


def crash_infra_code(rows: pd.DataFrame) -> pd.Series:
    """One infra_code per crash (index num_acc).

    The street fields (lieux) are the same for every bike of a crash; only the
    manoeuvre rules (``manv=...``: bus lane, contraflow) can differ from one bike to
    another. They are the most specific information on where the crash happened, so a
    code given by a manoeuvre rule wins; otherwise the code of the first bike is kept.
    """
    ordered = rows.assign(_street_rule=~rows["infra_rule"].str.startswith("manv="))
    ordered = ordered.sort_values(["num_acc", "_street_rule", "id_vehicule", "id_usager"], na_position="last")
    return ordered.drop_duplicates("num_acc").set_index("num_acc")["infra_code"]


def run(settings: Settings) -> dict:
    rows = read_parquet(files.cyclists_matched(settings))
    result = rows.apply(lambda r: classify(r, settings.use_osm_infra_fallback), axis=1, result_type="expand")
    rows[["infra_code", "infra_source", "infra_rule"]] = result if len(rows) else None
    unexpected = set(rows["infra_code"]) - set(INFRA_TYPES) - {UNKNOWN}
    if unexpected:
        raise ValueError(f"unexpected infra_code values: {unexpected}")
    rows["crash_infra_code"] = rows["num_acc"].map(crash_infra_code(rows)) if len(rows) else None
    write_parquet(rows, files.cyclists_infra(settings))

    summary = {
        "rows": len(rows),
        "infra_code": {str(k): int(v) for k, v in rows["infra_code"].value_counts().items()},
        "infra_source": {str(k): int(v) for k, v in rows["infra_source"].value_counts().items()},
        "crash_infra_code": {str(k): int(v) for k, v in
                             rows.drop_duplicates("num_acc")["crash_infra_code"].value_counts().items()},
    }
    log.info("Infrastructure: %s", summary)
    return summary
