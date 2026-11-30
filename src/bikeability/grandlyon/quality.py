"""Step 4 - data-quality checks of the Grand Lyon lanes.

Written to Data/output/grandlyon/grandlyon_quality.json. A failed "error" check stops the DAG.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone

import geopandas as gpd

from bikeability.config import Settings
from bikeability.grandlyon import files
from bikeability.io_utils import read_parquet, write_json

log = logging.getLogger(__name__)


class DataQualityError(RuntimeError):
    pass


def run(settings: Settings) -> dict:
    lanes = gpd.read_parquet(files.staging(settings, "lanes"))
    matched = read_parquet(files.staging(settings, "segment_lanes"))
    built = lanes[lanes["is_built"]]
    used = {int(g) for gids in matched["gl_gids"] for g in str(gids).split(",") if g}
    checks = []

    def add(name, severity, passed, value, expected):
        checks.append({"name": name, "severity": severity, "passed": bool(passed), "value": value,
                       "expected": expected})

    add("lanes_not_empty", "error", len(lanes) > 0, len(lanes), "> 0")
    add("lane_gid_unique", "error", not lanes["gid"].duplicated().any(), int(lanes["gid"].duplicated().sum()), "0")
    unmapped = sorted({str(v) for v in lanes.loc[lanes["type_status"] == "unmapped", "typeamenagement"]})
    add("lane_types_mapped", "warning", not unmapped, unmapped, "every typeamenagement in TYPES")
    share = round(float(built["gid"].astype(int).isin(used).mean()), 3) if len(built) else 0.0
    add("built_lanes_matched", "warning", share >= 0.8, share, ">= 0.8 of the built lanes on an OSM street")
    agree = round(float(matched["sources_agree"].mean()), 3) if len(matched) else None
    add("sources_agree", "warning", agree is None or agree >= 0.5, agree, ">= 0.5 (OSM and Grand Lyon agree)")

    failed = [c["name"] for c in checks if c["severity"] == "error" and not c["passed"]]
    report = {"checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "checks": checks,
              "failed_errors": failed,
              "warnings": [c["name"] for c in checks if c["severity"] == "warning" and not c["passed"]]}
    write_json(report, files.quality_report(settings))
    if failed:
        raise DataQualityError(f"Grand Lyon checks failed: {failed}")
    return {k: report[k] for k in ("failed_errors", "warnings")} | {"checks": len(checks)}
