"""Step 2 - Grand Lyon cycle lanes in the infra_code vocabulary.

Only built lanes (validite = "Validé") are matched to streets; lanes still in project are
kept in the file with is_built = false. "Goulotte ou rampe" (a wheel ramp along stairs)
is not a place to ride and is dropped.
"""

from __future__ import annotations

import logging
import unicodedata

import geopandas as gpd
import pandas as pd

from bikeability.config import WGS84, Settings
from bikeability.grandlyon import files
from bikeability.io_utils import write_parquet

log = logging.getLogger(__name__)

TYPES = {
    "piste cyclable": "TRACK",
    "voie verte": "SHARED_PATH",
    "bande cyclable": "LANE",
    "chaussee a voie centrale banalisee (cvcb)": "LANE",
    "couloir bus velo elargi": "BUS_LANE",
    "couloir bus velo non elargi": "BUS_LANE",
    "double sens cyclable": "CONTRAFLOW",
    "velorue": "CALM_STREET",
}
IGNORED = {"goulotte ou rampe"}
CALM_ZONES = {"zone 30", "zone de rencontre", "aire pietonne"}


def key(text: object) -> str:
    if not isinstance(text, str):
        return ""
    text = unicodedata.normalize("NFKD", text)
    return " ".join("".join(c for c in text if not unicodedata.combining(c)).lower().split())


def infra_code(type_amenagement: object) -> tuple[str | None, str]:
    """(infra_code, status) with status mapped, empty, ignored or unmapped."""
    k = key(type_amenagement)
    if not k:
        return None, "empty"
    if k in IGNORED:
        return None, "ignored"
    code = TYPES.get(k)
    return (code, "mapped") if code else (None, "unmapped")


def grandlyon_values() -> dict[str, list[str]]:
    """Grand Lyon types per infra_code, for dim_infrastructure.grandlyon_values."""
    labels = {
        "piste cyclable": "Piste Cyclable", "voie verte": "Voie verte", "bande cyclable": "Bande Cyclable",
        "chaussee a voie centrale banalisee (cvcb)": "Chaussée à voie centrale banalisée (CVCB)",
        "couloir bus velo elargi": "Couloir bus vélo élargi",
        "couloir bus velo non elargi": "Couloir bus vélo non élargi",
        "double sens cyclable": "Double sens cyclable", "velorue": "Vélorue",
    }
    out: dict[str, list[str]] = {}
    for k, code in TYPES.items():
        out.setdefault(code, []).append(labels[k])
    return out


def stage(settings: Settings) -> dict:
    path = files.latest_raw_layer(settings, "lanes")
    raw = gpd.read_file(path).set_crs(WGS84, allow_override=True)
    lanes = raw[raw.geometry.notna() & ~raw.geometry.is_empty].copy()

    first = lanes["typeamenagement"].map(infra_code)
    second = lanes["typeamenagement2"].map(infra_code) if "typeamenagement2" in lanes else pd.Series(
        [(None, "empty")] * len(lanes), index=lanes.index)
    lanes["infra_code"] = [a[0] or b[0] for a, b in zip(first, second)]
    lanes["infra_code2"] = [b[0] if a[0] else None for a, b in zip(first, second)]
    lanes["type_status"] = [
        "unmapped" if "unmapped" in (a[1], b[1]) else "ignored" if a[0] is None and "ignored" in (a[1], b[1])
        else "mapped" if a[0] or b[0] else "empty" for a, b in zip(first, second)]
    lanes["is_built"] = lanes["validite"].map(key).eq("valide")
    lanes["calm_zone"] = lanes["zonecirculationapaisee"].map(key).isin(CALM_ZONES)
    lanes["nom"] = lanes["nom"].map(lambda v: " ".join(v.split()) if isinstance(v, str) else None)

    columns = ["gid", "nom", "insee1", "reseau", "typeamenagement", "typeamenagement2", "infra_code", "infra_code2",
               "type_status", "positionnement", "typologiepiste", "localisation", "zonecirculationapaisee",
               "calm_zone", "anneelivraison", "longueur", "validite", "is_built", "geometry"]
    lanes = lanes[[c for c in columns if c in lanes.columns]]
    write_parquet(lanes, files.staging(settings, "lanes"))

    summary = {
        "source": path.name,
        "features": len(raw),
        "without_geometry": int(len(raw) - len(lanes)),
        "built": int(lanes["is_built"].sum()),
        "planned": int((~lanes["is_built"]).sum()),
        "by_status": lanes["type_status"].value_counts().to_dict(),
        "unmapped_types": sorted({str(v) for v in lanes.loc[lanes["type_status"] == "unmapped", "typeamenagement"]}),
        "by_infra_code": lanes.loc[lanes["is_built"], "infra_code"].value_counts().to_dict(),
    }
    log.info("lanes staged: %s", summary)
    return summary
