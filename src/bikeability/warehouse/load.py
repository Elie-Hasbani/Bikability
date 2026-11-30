from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from typing import Any, Callable, Mapping

from bikeability.config import Settings, baac_years
from bikeability.warehouse import bronze, dbt
from bikeability.warehouse.db import WarehouseSettings

log = logging.getLogger(__name__)

# Bronze loads (Python) then dbt build (silver, snapshot, gold, tests). load_bronze_crashes
# runs once per BAAC year.
YEARLY_STEPS = ("load_bronze_crashes",)
STEPS: dict[str, Callable[[Settings, WarehouseSettings], dict]] = {
    "create_bronze": lambda settings, dwh: bronze.create_schema(dwh),
    "load_bronze_segments": bronze.load_osm_segments,
    "load_bronze_crashes": bronze.load_crashes,
    "load_bronze_velov_polls": bronze.load_velov_polls,
    "load_bronze_velov": bronze.load_velov,
    "load_bronze_grandlyon": bronze.load_grandlyon_lanes,
    "dbt_build": lambda settings, dwh: dbt.build(dwh),
}


def run_step(step: str, params: Mapping[str, Any] | None = None, settings: Settings | None = None,
             dwh: WarehouseSettings | None = None) -> dict:
    """Run one step. `params` are Airflow DAG params (they override env variables);
    `dwh` defaults to the DWH_* environment variables."""
    if step not in STEPS:
        raise KeyError(f"unknown step '{step}', expected one of {list(STEPS)}")
    settings = settings or Settings.from_params(params)
    dwh = dwh or WarehouseSettings.from_env()
    start = time.perf_counter()
    log.info("Warehouse step '%s' - year %s - %s", step, settings.year, dwh.describe())
    summary = STEPS[step](settings, dwh)
    log.info("Step '%s' done in %.1f s", step, time.perf_counter() - start)
    return json.loads(json.dumps(summary, default=str))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load the bronze layer, then build silver and gold with dbt")
    parser.add_argument("--year", type=int, action="append",
                        help="BAAC year of the crashes (repeatable; default: BAAC_FIRST_YEAR-BAAC_LAST_YEAR)")
    parser.add_argument("--data-dir", help="data folder (default: env BIKEABILITY_DATA_DIR or <repo>/Data)")
    parser.add_argument("--osm-pbf", dest="osm_pbf_file", help="file name in Data/Map (default: newest *.osm.pbf)")
    parser.add_argument("--step", choices=list(STEPS), action="append", help="run only this step (repeatable)")
    parser.add_argument("--recreate", action="store_true",
                        help="drop the bronze, silver, snapshots and gold schemas first (all their data)")
    args = vars(parser.parse_args(argv))

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s - %(message)s")
    steps = args.pop("step") or list(STEPS)
    years = args.pop("year") or baac_years()
    if args.pop("recreate"):
        print(json.dumps(bronze.create_schema(WarehouseSettings.from_env(), recreate=True), indent=2))
    for step in steps:
        for year in (years if step in YEARLY_STEPS else years[-1:]):
            summary = run_step(step, settings=Settings.from_env(**args, year=year))
            label = f"{step} {year}" if step in YEARLY_STEPS else step
            print(f"\n== {label}\n{json.dumps(summary, indent=2, ensure_ascii=False)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
