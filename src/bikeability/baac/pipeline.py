"""Run the BAAC pipeline, step by step (Airflow) or end to end (command line).

Every year from BAAC_FIRST_YEAR to BAAC_LAST_YEAR (2021-2025) is processed. A year
whose 4 csv files are not all in Data/BAAC fails at its first step (check_files);
the other years still run, and the command ends with an error.

Command line, from the repository root::

    PYTHONPATH=src python -m bikeability.baac.pipeline                     # every year 2021-2025
    PYTHONPATH=src python -m bikeability.baac.pipeline --year 2024         # one year (repeatable)
    PYTHONPATH=src python -m bikeability.baac.pipeline --year 2024 --step match_osm_streets
    PYTHONPATH=src python -m bikeability.baac.pipeline --list
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from typing import Any, Callable, Mapping

from bikeability import osm_reference
from bikeability.baac import export, infra_code, ingest, quality, street_matching, transform
from bikeability.config import Settings, baac_years

log = logging.getLogger(__name__)

# Shared by every year (run once).
GLOBAL_STEPS: dict[str, Callable[[Settings], dict]] = {
    "build_osm_reference": osm_reference.build_reference,
}
# Run for each year, in this order: each step reads the files written by the previous ones.
YEAR_STEPS: dict[str, Callable[[Settings], dict]] = {
    "check_files": ingest.check_files,
    "ingest_csv": ingest.run,
    "filter_grand_lyon": transform.filter_grand_lyon,
    "filter_bikes": transform.filter_bikes,
    "merge_tables": transform.merge_tables,
    "match_osm_streets": street_matching.run,
    "assign_infra_code": infra_code.run,
    "quality_checks": quality.run,
    "export_json": export.run,
}
STEPS = {**GLOBAL_STEPS, **YEAR_STEPS}


def _jsonable(value: Any) -> Any:
    """Plain Python types only (Airflow stores step summaries as XCom JSON)."""
    return json.loads(json.dumps(value, default=str))


def run_step(step: str, params: Mapping[str, Any] | None = None, settings: Settings | None = None) -> dict:
    """Run one step. `params` are Airflow DAG params (they override env variables),
    including "year" for the yearly steps."""
    if step not in STEPS:
        raise KeyError(f"unknown step '{step}', expected one of {list(STEPS)}")
    settings = settings or Settings.from_params(params)
    start = time.perf_counter()
    log.info("BAAC step '%s' - year %s - data %s", step, settings.year, settings.data_dir)
    summary = STEPS[step](settings)
    log.info("Step '%s' done in %.1f s", step, time.perf_counter() - start)
    return _jsonable(summary)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="BAAC cyclist-crash pipeline (Grand Lyon)")
    parser.add_argument("--year", type=int, action="append",
                        help="BAAC vintage (repeatable; default: every year BAAC_FIRST_YEAR-BAAC_LAST_YEAR)")
    parser.add_argument("--data-dir", help="data folder (default: env BIKEABILITY_DATA_DIR or <repo>/Data)")
    parser.add_argument("--osm-pbf", dest="osm_pbf_file", help="file name in Data/Map (default: newest *.osm.pbf)")
    parser.add_argument("--step", choices=list(STEPS), action="append", help="run only this step (repeatable)")
    parser.add_argument("--intersection-radius", dest="intersection_radius_m", type=float)
    parser.add_argument("--max-snap-distance", dest="max_snap_distance_m", type=float)
    parser.add_argument("--name-search-radius", dest="name_search_radius_m", type=float)
    parser.add_argument("--min-match-rate", type=float)
    parser.add_argument("--no-osm-infra-fallback", dest="use_osm_infra_fallback", action="store_false", default=None)
    parser.add_argument("--force-osm-rebuild", action="store_true", default=None)
    parser.add_argument("--list", action="store_true", help="list the steps and exit")
    args = vars(parser.parse_args(argv))

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s - %(message)s")
    if args.pop("list"):
        print("\n".join(STEPS))
        return 0
    steps = args.pop("step") or list(STEPS)
    years = args.pop("year") or baac_years()

    for step in (s for s in steps if s in GLOBAL_STEPS):
        summary = run_step(step, settings=Settings.from_env(**args, year=years[0]))
        print(f"\n== {step}\n{json.dumps(summary, indent=2, ensure_ascii=False)}")
    failed: dict[int, str] = {}
    for year in years:
        settings = Settings.from_env(**args, year=year)
        try:
            for step in (s for s in steps if s in YEAR_STEPS):
                summary = run_step(step, settings=settings)
                print(f"\n== {year} {step}\n{json.dumps(summary, indent=2, ensure_ascii=False)}")
        except Exception as error:  # the other years still run
            log.error("BAAC %s failed: %s", year, error)
            failed[year] = f"{type(error).__name__}: {error}"
    if failed:
        print("\nFAILED years:\n" + "\n".join(f"  {year}: {message}" for year, message in failed.items()))
        return 1
    print(f"\nAll years processed: {years}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
