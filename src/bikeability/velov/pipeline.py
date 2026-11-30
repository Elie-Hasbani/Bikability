"""Run the Vélo'v pipeline.

    PYTHONPATH=src python -m bikeability.velov.pipeline --step poll_status
    PYTHONPATH=src python -m bikeability.velov.pipeline            # stations, station days, matching, checks
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from typing import Any, Callable, Mapping

from bikeability.config import Settings
from bikeability.velov import gbfs, matching, quality, stats

log = logging.getLogger(__name__)

STEPS: dict[str, Callable[[Settings], dict]] = {
    "poll_status": gbfs.poll_status,
    "download_stations": gbfs.download_stations,
    "station_days": stats.run,
    "match_stations": matching.run,
    "quality_checks": quality.run,
}
DEFAULT_STEPS = ["download_stations", "station_days", "match_stations", "quality_checks"]


def run_step(step: str, params: Mapping[str, Any] | None = None, settings: Settings | None = None) -> dict:
    settings = settings or Settings.from_params(params)
    log.info("Vélo'v step '%s' - data %s", step, settings.data_dir)
    return json.loads(json.dumps(STEPS[step](settings), default=str))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Vélo'v polls and per-station statistics")
    parser.add_argument("--step", choices=list(STEPS), action="append")
    parser.add_argument("--data-dir")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s - %(message)s")
    settings = Settings.from_env(data_dir=args.data_dir)
    for step in args.step or DEFAULT_STEPS:
        print(f"\n== {step}\n{json.dumps(run_step(step, settings=settings), indent=2, ensure_ascii=False)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
