"""Step 7 - data-quality checks.

Every check is recorded in Data/output/baac/bike_crashes_grand_lyon_<year>_quality.json.
Checks of severity "error" stop the pipeline (the csv is not exported) when they
fail; "warning" checks are only reported.
"""

from __future__ import annotations

import logging
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import shapely

from bikeability import osm_reference
from bikeability.baac import files
from bikeability.baac.schema import BIKE_CATV, CYCLIST_KEY, SEVERITY
from bikeability.config import Settings
from bikeability.infrastructure import UNKNOWN
from bikeability.io_utils import read_parquet, write_json

log = logging.getLogger(__name__)


class DataQualityError(RuntimeError):
    """Raised when at least one blocking check fails."""


@dataclass
class Check:
    name: str
    description: str
    severity: str  # "error" blocks the pipeline, "warning" is only reported
    passed: bool
    value: Any
    expected: str


def _share(mask: pd.Series) -> float:
    return round(float(mask.mean()), 4) if len(mask) else 1.0


def run_checks(settings: Settings) -> list[Check]:
    caract = read_parquet(files.raw_table(settings, "caract"))
    vehicles = read_parquet(files.raw_table(settings, "vehicules"))
    users = read_parquet(files.raw_table(settings, "usagers"))
    rejects = read_parquet(files.rejects(settings))
    rows = read_parquet(files.cyclists_infra(settings))
    crashes = rows.drop_duplicates("num_acc")
    checks: list[Check] = []

    def add(name: str, description: str, severity: str, passed: bool, value: Any, expected: str) -> None:
        checks.append(Check(name, description, severity, bool(passed), value, expected))

    # Uniqueness
    duplicated = int(caract["num_acc"].duplicated().sum())
    add("caract_num_acc_unique", "Num_Acc is unique in the caract file of the year",
        "error", duplicated == 0, duplicated, "0 duplicate")
    duplicated_rows = int(rows.duplicated(list(CYCLIST_KEY)).sum())
    add("output_key_unique", "(num_acc, id_vehicule, id_usager) is unique in the output",
        "error", duplicated_rows == 0, duplicated_rows, "0 duplicate")

    # Referential integrity, on the crashes of the output
    scope_users = users[users["num_acc"].isin(crashes["num_acc"])]
    orphans = int((~scope_users["id_vehicule"].isin(vehicles["id_vehicule"])).sum())
    add("usagers_vehicle_exists", "every id_vehicule of usagers exists in vehicules (output crashes)",
        "error", orphans == 0, orphans, "0 orphan user")
    unknown_crash = int((~rows["num_acc"].isin(caract["num_acc"])).sum())
    add("crash_exists_in_caract", "every output row refers to a crash of caract",
        "error", unknown_crash == 0, unknown_crash, "0 row")

    # Nulls and ranges
    polygon = osm_reference.load_boundary(settings).geometry.union_all()
    inside = shapely.contains_xy(polygon, crashes["lon"].to_numpy(float), crashes["lat"].to_numpy(float))
    add("coordinates_inside_grand_lyon", "every crash has lat/long inside the Métropole de Lyon",
        "error", bool(inside.all()), int((~inside).sum()), "0 crash outside")
    add("rhone_crashes_without_coordinates", "crashes of dep 69 dropped for missing coordinates (see 'rejects')",
        "warning", len(rejects) == 0, len(rejects), "0 crash")
    not_bike = int((~rows["catv"].isin(BIKE_CATV)).sum())
    add("rows_are_bikes", "every row is a bicycle or an e-bike (catv 1 / 80)",
        "error", not_bike == 0, not_bike, "0 row")
    bad_grav = int((rows["grav"].notna() & ~rows["grav"].isin(list(SEVERITY))).sum())
    add("grav_domain", "grav is one of 1, 2, 3, 4", "error", bad_grav == 0, bad_grav, "0 row")
    bad_birth = int((rows["an_nais"].notna() & ~rows["an_nais"].between(1900, settings.year)).sum())
    add("birth_year_range", f"an_nais between 1900 and {settings.year}", "warning", bad_birth == 0, bad_birth, "0 row")
    outside_dep = int((~crashes["dep"].eq("69")).sum())
    add("crashes_in_dep_69", "crashes located in the Métropole are declared in dep 69",
        "warning", outside_dep == 0, outside_dep, "0 crash")

    # Street matching
    match_rate = _share(crashes["osm_way_id"].notna())
    add("osm_match_rate", "share of crashes attached to an OSM street", "error",
        match_rate >= settings.min_match_rate, match_rate, f">= {settings.min_match_rate}")
    named = crashes[crashes["osm_way_id"].notna() & crashes["name_similarity"].notna()]
    agreement = _share(named["name_similarity"] >= settings.name_match_threshold)
    add("osm_name_agreement", "matched crashes whose OSM street name agrees with the BAAC address",
        "warning", agreement >= 0.8, agreement, ">= 0.8")
    no_road = int(crashes["road_name"].isna().sum())
    add("road_name_not_null", "every crash has a road name (key of the output JSON)",
        "error", no_road == 0, no_road, "0 crash")
    osm_named = _share(crashes["road_name_source"].str.startswith("osm_").fillna(False))
    add("road_name_from_osm", "crashes whose road name comes from the .osm.pbf (else from BAAC)",
        "warning", osm_named >= 0.95, osm_named, ">= 0.95")

    # Infrastructure
    coverage = _share(rows["infra_code"] != UNKNOWN)
    add("infra_code_coverage", "rows with a known infra_code", "warning", coverage >= 0.8, coverage, ">= 0.8")
    return checks


def run(settings: Settings) -> dict:
    checks = run_checks(settings)
    failed = [c for c in checks if not c.passed and c.severity == "error"]
    warnings = [c for c in checks if not c.passed and c.severity == "warning"]
    report = {
        "year": settings.year,
        "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "status": "failed" if failed else "passed",
        "errors": len(failed),
        "warnings": len(warnings),
        "checks": [asdict(c) for c in checks],
        # Crashes dropped because of bad data (dep 69 without usable coordinates).
        "rejects": read_parquet(files.rejects(settings)).astype(object)
                   .where(lambda df: df.notna(), None).to_dict(orient="records"),
    }
    write_json(report, files.quality_report(settings))

    for check in checks:
        level = logging.INFO if check.passed else (logging.ERROR if check.severity == "error" else logging.WARNING)
        log.log(level, "[%s] %s: %s (expected %s)", "OK" if check.passed else check.severity.upper(),
                check.name, check.value, check.expected)
    if failed:
        raise DataQualityError(f"{len(failed)} data-quality check(s) failed: {[c.name for c in failed]} "
                               f"(report: {files.quality_report(settings)})")
    return {"status": report["status"], "errors": 0, "warnings": len(warnings),
            "report": str(files.quality_report(settings))}
