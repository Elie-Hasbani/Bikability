"""Run the Grand Lyon pipeline, step by step (Airflow) or end to end (command line).

    PYTHONPATH=src python -m bikeability.grandlyon.pipeline
    PYTHONPATH=src python -m bikeability.grandlyon.pipeline --step match_lanes
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from typing import Any, Callable, Mapping

from bikeability.config import Settings
from bikeability.grandlyon import lanes, matching, quality, wfs

log = logging.getLogger(__name__)

STEPS: dict[str, Callable[[Settings], dict]] = {
    "download_layers": wfs.download_layers,
    "stage_lanes": lanes.stage,
    "match_lanes": matching.run,
    "quality_checks": quality.run,
}


def run_step(step: str, params: Mapping[str, Any] | None = None, settings: Settings | None = None) -> dict:
    settings = settings or Settings.from_params(params)
    log.info("Grand Lyon step '%s' - data %s", step, settings.data_dir)
    return json.loads(json.dumps(STEPS[step](settings), default=str))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Grand Lyon cycle lanes")
    parser.add_argument("--step", choices=list(STEPS), action="append")
    parser.add_argument("--data-dir")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s - %(message)s")
    settings = Settings.from_env(data_dir=args.data_dir)
    for step in args.step or list(STEPS):
        print(f"\n== {step}\n{json.dumps(run_step(step, settings=settings), indent=2, ensure_ascii=False)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
