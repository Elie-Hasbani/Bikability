"""Load the gold layer, step by step (Airflow) or end to end (command line).

    PYTHONPATH=src python -m bikeability.warehouse.load                  # every step, year from BAAC_YEAR
    PYTHONPATH=src python -m bikeability.warehouse.load --year 2025
    PYTHONPATH=src python -m bikeability.warehouse.load --step load_dim_segment
    PYTHONPATH=src python -m bikeability.warehouse.load --recreate       # drop and recreate the schema first

Connection settings: DWH_* environment variables (see bikeability.warehouse.db).
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from typing import Any, Callable, Mapping

from bikeability.config import Settings
from bikeability.warehouse import dim_date, dim_infrastructure, dim_segment, fact_crashes, schema
from bikeability.warehouse.db import WarehouseSettings

log = logging.getLogger(__name__)

# Order matters: the fact table needs every dimension.
STEPS: dict[str, Callable[[Settings, WarehouseSettings], dict]] = {
    "create_schema": lambda settings, dwh: schema.create_schema(dwh),
    "load_dim_date": dim_date.load,
    "load_dim_infrastructure": dim_infrastructure.load,
    "load_dim_segment": dim_segment.load,
    "load_fact_crashes": fact_crashes.load,
}


def run_step(step: str, params: Mapping[str, Any] | None = None, settings: Settings | None = None) -> dict:
    """Run one step. `params` are Airflow DAG params (they override env variables)."""
    if step not in STEPS:
        raise KeyError(f"unknown step '{step}', expected one of {list(STEPS)}")
    settings = settings or Settings.from_params(params)
    dwh = WarehouseSettings.from_env()
    start = time.perf_counter()
    log.info("Warehouse step '%s' - year %s - %s", step, settings.year, dwh.describe())
    summary = STEPS[step](settings, dwh)
    log.info("Step '%s' done in %.1f s", step, time.perf_counter() - start)
    return json.loads(json.dumps(summary, default=str))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load the gold star schema (PostgreSQL)")
    parser.add_argument("--year", type=int, help="BAAC year of the crashes (default: env BAAC_YEAR or 2025)")
    parser.add_argument("--data-dir", help="data folder (default: env BIKEABILITY_DATA_DIR or <repo>/Data)")
    parser.add_argument("--osm-pbf", dest="osm_pbf_file", help="file name in Data/Map (default: newest *.osm.pbf)")
    parser.add_argument("--step", choices=list(STEPS), action="append", help="run only this step (repeatable)")
    parser.add_argument("--recreate", action="store_true", help="drop the schema and all its data first")
    args = vars(parser.parse_args(argv))

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s - %(message)s")
    steps = args.pop("step") or list(STEPS)
    if args.pop("recreate"):
        print(json.dumps(schema.create_schema(WarehouseSettings.from_env(), recreate=True), indent=2))
    settings = Settings.from_env(**args)
    for step in steps:
        summary = run_step(step, settings=settings)
        print(f"\n== {step}\n{json.dumps(summary, indent=2, ensure_ascii=False)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
