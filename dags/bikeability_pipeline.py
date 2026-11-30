from __future__ import annotations

import logging
import os
import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param, TaskGroup

log = logging.getLogger(__name__)

# Pipeline code: <repo>/src next to this dags folder, or the folder named by PYTHONPATH in Docker.
SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if SRC_DIR.is_dir() and str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from bikeability.config import baac_years  # noqa: E402  (after the sys.path set-up)

YEARS = baac_years()  # 2021 ... 2025 unless BAAC_FIRST_YEAR / BAAC_LAST_YEAR say otherwise
BAAC_STEPS = (
    "check_files",
    "ingest_csv",
    "filter_grand_lyon",
    "filter_bikes",
    "merge_tables",
    "match_osm_streets",
    "assign_infra_code",
    "quality_checks",
    "export_json",
)



def warehouse_settings():
    """Warehouse connection: the Airflow Connection DWH_CONN_ID (default "bikeability_dwh")
    when it exists, else the DWH_* environment variables (None)."""
    from airflow.exceptions import AirflowNotFoundException
    from airflow.sdk import Connection
    from bikeability.warehouse.db import WarehouseSettings

    conn_id = os.environ.get("DWH_CONN_ID", "bikeability_dwh")
    try:
        return WarehouseSettings.from_airflow_connection(Connection.get(conn_id))
    except AirflowNotFoundException:
        log.info("No Airflow connection '%s': using the DWH_* environment variables", conn_id)
        return None


def run_pipeline_step(step: str, runner: str = "baac", year: int | None = None, **context) -> dict:
    """Run one step of the pipeline `runner` (baac, grandlyon, velov or warehouse) with the
    params of this DAG run, for `year` (yearly steps) or the default year (steps shared by every year)."""
    params = dict(context["params"])
    if year is not None:
        params["year"] = year
    # Imported here so that parsing the DAG file stays fast (geopandas is only needed at run time).
    if runner == "warehouse":
        from bikeability.warehouse.load import run_step

        return run_step(step, params, dwh=warehouse_settings())
    if runner == "grandlyon":
        from bikeability.grandlyon.pipeline import run_step
    elif runner == "velov":
        from bikeability.velov.pipeline import run_step
    else:
        from bikeability.baac.pipeline import run_step

    return run_step(step, params)


def python_step(step: str, runner: str = "baac", year: int | None = None, task_id: str | None = None,
                **kwargs) -> PythonOperator:
    return PythonOperator(task_id=task_id or step, python_callable=run_pipeline_step,
                          op_kwargs={"step": step, "runner": runner, "year": year}, **kwargs)


def placeholder(task_id: str, what: str) -> EmptyOperator:
    """Mock task: does nothing, only shows where the real task will sit in the pipeline."""
    return EmptyOperator(task_id=task_id, doc_md=f"**Mock (EmptyOperator)** - to do: {what}")


with DAG(
    dag_id="bikeability_pipeline",
    description="Bikeability index of Lyon: ingestion, BAAC cyclist crashes, bronze/silver/gold",
    schedule="@monthly",
    start_date=pendulum.datetime(2026, 11, 1, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,  # two runs would write the same files
    max_active_tasks=8,
    default_args={"owner": "bikeability", "retries": 1, "retry_delay": timedelta(minutes=1)},
    params={
        "osm_pbf_file": Param(os.environ.get("OSM_PBF_FILE", ""), type="string", title="OSM extract",
                              description="File name in Data/Map. Empty = most recent *.osm.pbf."),
        "intersection_radius_m": Param(15, type="number", minimum=1, maximum=100,
                                       description="Radius of the circle drawn around crashes at an intersection."),
        "max_snap_distance_m": Param(50, type="number", minimum=1, maximum=500,
                                     description="A crash farther than this from every street stays unmatched."),
        "name_search_radius_m": Param(500, type="number", minimum=0, maximum=2000,
                                      description="Unnamed OSM segment: radius searched for the OSM street "
                                                  "named like the crash address."),
        "name_match_threshold": Param(80, type="number", minimum=0, maximum=100,
                                      description="Minimum street-name similarity (0-100) for a name match."),
        "min_match_rate": Param(0.9, type="number", minimum=0, maximum=1,
                                description="Data-quality gate: minimum share of crashes matched to a street."),
        "use_osm_infra_fallback": Param(True, type="boolean",
                                        description="Use OSM tags when BAAC fields cannot give the infra_code."),
        "force_osm_rebuild": Param(False, type="boolean",
                                   description="Rebuild the OSM reference layers even if the cache is valid."),
    },
    tags=["bikeability", "baac", "osm", "grandlyon", "velov"],
) as dag:
    start = EmptyOperator(task_id="start")

    # ------------------------------------------------------------------ landing zone
    with TaskGroup("ingestion", tooltip="Download each source into the landing zone (Data/...)"):
        # Geofabrik Rhône-Alpes extract into Data/Map (only when a newer one is published).
        download_osm = python_step("download_osm", task_id="download_osm_pbf")
        # The 4 BAAC csv files of every year, from data.gouv.fr into Data/BAAC (only missing/changed ones).
        download_baac = python_step("download_csv", task_id="download_baac_csv")
        ingest_grandlyon = python_step("download_layers", runner="grandlyon", task_id="ingest_grandlyon_wfs")
        ingest_velov = python_step("download_stations", runner="velov", task_id="ingest_velov_stations")
        ingest_services = placeholder("ingest_grandlyon_services", "bike parking and pumps from data.grandlyon.com (WFS)")
        ingest_criter = placeholder("ingest_criter", "yearly Criter car counts")
        ingest_terrain = placeholder("ingest_terrain", "elevations of the streets (slopes)")

    # ------------------------------------------------------------------ OSM street reference
    build_osm_reference = python_step("build_osm_reference")

    # ------------------------------------------------------------------ bronze layer in Postgres (Python)
    with TaskGroup("bronze", tooltip="Bronze tables in PostgreSQL, loaded from the staged files"):
        create_bronze = python_step("create_bronze", runner="warehouse")
        load_bronze_segments = python_step("load_bronze_segments", runner="warehouse")
        # MongoDB (Vélo'v landing store) -> bronze, one row per station and poll
        export_velov_polls = python_step("load_bronze_velov_polls", runner="warehouse",
                                         task_id="export_velov_polls_mongo")
        create_bronze >> [load_bronze_segments, export_velov_polls]

    # ------------------------------------------------------------------ BAAC, one group per year
    load_bronze_crashes = []
    for year in YEARS:
        with TaskGroup(f"baac_{year}", tooltip=f"BAAC {year}: csv -> cyclist crashes -> JSON -> bronze"):
            tasks = [python_step(step, year=year) for step in BAAC_STEPS]
            tasks.append(python_step("load_bronze_crashes", runner="warehouse", year=year))
            for upstream, downstream in zip(tasks, tasks[1:]):
                upstream >> downstream
        check_files, filter_grand_lyon, load_year = tasks[0], tasks[BAAC_STEPS.index("filter_grand_lyon")], tasks[-1]
        download_baac >> check_files
        build_osm_reference >> filter_grand_lyon
        create_bronze >> load_year
        load_bronze_crashes.append(load_year)

    # ------------------------------------------------------------------ other sources -> staging
    with TaskGroup("grandlyon", tooltip="Cycle lanes -> OSM streets"):
        grandlyon = [python_step(step, runner="grandlyon") for step in ("stage_lanes", "match_lanes", "quality_checks")]
        grandlyon.append(python_step("load_bronze_grandlyon", runner="warehouse"))
        for upstream, downstream in zip(grandlyon, grandlyon[1:]):
            upstream >> downstream

    with TaskGroup("velov", tooltip="Vélo'v polls -> station days -> OSM streets"):
        velov = [python_step(step, runner="velov") for step in ("station_days", "match_stations", "quality_checks")]
        velov.append(python_step("load_bronze_velov", runner="warehouse"))
        for upstream, downstream in zip(velov, velov[1:]):
            upstream >> downstream

    load_services = placeholder("load_services", "parking, pumps and Criter flows of every OSM street")
    load_terrain = placeholder("load_terrain", "average and max gradient of every OSM street")

    # ------------------------------------------------------------------ silver + gold with dbt (last task)
    # dbt build: seeds, silver views, the segment snapshot (SCD 2), gold dimensions and facts,
    # then every dbt test. A failing test fails the task.
    dbt_build = python_step("dbt_build", runner="warehouse")

    # ------------------------------------------------------------------ dependencies
    start >> [download_osm, download_baac, ingest_grandlyon, ingest_velov, ingest_services, ingest_criter,
              ingest_terrain, create_bronze]
    download_osm >> build_osm_reference >> load_bronze_segments
    ingest_grandlyon >> grandlyon[0]
    build_osm_reference >> [grandlyon[1], velov[1]]
    [ingest_services, ingest_criter] >> load_services
    ingest_terrain >> load_terrain
    ingest_velov >> velov[0]
    create_bronze >> [grandlyon[-1], velov[-1]]
    velov[0] >> export_velov_polls  # after station_days read the polls (dbt test compares both)
    [load_bronze_segments, export_velov_polls, *load_bronze_crashes, grandlyon[-1], velov[-1], load_services,
     load_terrain] >> dbt_build
