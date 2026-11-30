"""
# Vélo'v polls

Every 15 minutes, the GBFS `station_status` of every Vélo'v station is appended as one line to
`Data/Velov/status/YYYY-MM-DD.jsonl`. History only exists from the first poll, so keep this DAG on.
The station list (`station_information`) is refreshed once a day by `velov_stations`.
"""

from __future__ import annotations

import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if SRC_DIR.is_dir() and str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))


def run(step: str) -> dict:
    from bikeability.velov.pipeline import run_step

    return run_step(step)


DEFAULTS = {"owner": "bikeability", "retries": 2, "retry_delay": timedelta(minutes=2)}
START = pendulum.datetime(2026, 11, 1, tz="Europe/Paris")

with DAG(dag_id="velov_poll", doc_md=__doc__, schedule="*/15 * * * *", start_date=START, catchup=False,
         max_active_runs=1, default_args=DEFAULTS, tags=["bikeability", "velov"]):
    PythonOperator(task_id="poll_status", python_callable=run, op_kwargs={"step": "poll_status"},
                   execution_timeout=timedelta(minutes=5))

with DAG(dag_id="velov_stations", doc_md=__doc__, schedule="15 3 * * *", start_date=START, catchup=False,
         max_active_runs=1, default_args=DEFAULTS, tags=["bikeability", "velov"]):
    PythonOperator(task_id="download_stations", python_callable=run, op_kwargs={"step": "download_stations"})
