# Runs the dbt project (dbt/ at the repository root) against the warehouse.
# dbt lives in its own virtualenv in the Docker image (DBT_BIN), so that its dependencies
# never conflict with Airflow's. The login is handed over through the DWH_* variables
# read by dbt/profiles.yml.

from __future__ import annotations

import json
import logging
import os
import subprocess
from collections import Counter
from pathlib import Path

from bikeability.warehouse.db import WarehouseSettings

log = logging.getLogger(__name__)

DEFAULT_PROJECT_DIR = Path(__file__).resolve().parents[3] / "dbt"


class DbtError(RuntimeError):
    pass


def project_dir() -> Path:
    return Path(os.environ.get("DBT_PROJECT_DIR") or DEFAULT_PROJECT_DIR)


def run(args: list[str], dwh: WarehouseSettings) -> dict:
    """Run `dbt <args>` and return a summary of target/run_results.json. Raises DbtError when
    dbt fails (a model error or a failing test)."""
    folder = project_dir()
    command = [os.environ.get("DBT_BIN", "dbt"), *args, "--project-dir", str(folder), "--profiles-dir", str(folder)]
    env = {**os.environ, "DWH_HOST": dwh.host, "DWH_PORT": str(dwh.port), "DWH_DB": dwh.dbname,
           "DWH_SCHEMA": dwh.schema, "DWH_USER": dwh.user, "DWH_PASSWORD": dwh.password}
    log.info("Running %s on %s", " ".join(command[:len(args) + 1]), dwh.describe())
    result = subprocess.run(command, env=env, cwd=folder, capture_output=True, text=True)
    for line in result.stdout.splitlines():
        log.info("dbt | %s", line)
    if result.stderr.strip():
        log.warning("dbt stderr | %s", result.stderr.strip())

    summary: dict = {"command": "dbt " + " ".join(args), "returncode": result.returncode}
    results_file = folder / "target" / "run_results.json"
    if results_file.is_file():
        results = json.loads(results_file.read_text(encoding="utf-8"))["results"]
        summary["status"] = dict(Counter(r["status"] for r in results))
        summary["not_ok"] = [{"node": r["unique_id"], "status": r["status"], "message": r.get("message")}
                             for r in results if r["status"] not in ("success", "pass")]
    if result.returncode != 0:
        tail = "\n".join(result.stdout.splitlines()[-25:])
        raise DbtError(f"dbt {' '.join(args)} failed (exit {result.returncode}):\n{tail}")
    return summary


def build(dwh: WarehouseSettings, full_refresh: bool = False) -> dict:
    """Seeds, silver models, the segment snapshot, gold models and every test, in dependency order."""
    return run(["build", *(["--full-refresh"] if full_refresh else [])], dwh)
