"""
# Bikeability index of Lyon - main pipeline

One DAG for the whole project (Airflow 3). Implemented so far:

* **build_osm_reference** - Métropole de Lyon boundary + bike-relevant streets read from
  the regional `.osm.pbf` (the street-name reference, never modified), cached in `Data/staging/osm/`.
* **baac_<year>** - one task group per BAAC year, 2021 to 2025 (`BAAC_FIRST_YEAR` /
  `BAAC_LAST_YEAR`): `check_files` fails if one of the 4 csv files of the year is missing in
  `Data/BAAC`; then cyclist crashes of the Grand Lyon, matched to OSM streets, with an
  `infra_code`, checked, exported to `Data/output/baac/bike_crashes_grand_lyon_<year>.json`
  (crashes grouped by OSM road name) and loaded into the warehouse (`load_fact_crashes`).
* **grandlyon** - Grand Lyon cycle lanes (WFS) in the infra_code vocabulary, matched to the OSM streets.
* **velov** - Vélo'v stations and the per-station day statistics of the polls written by the
  `velov_poll` DAG (every 15 min), matched to the OSM streets.
* **warehouse** - gold star schema in PostgreSQL (Airflow connection `bikeability_dwh`): `dim_date`,
  `dim_infrastructure`, `dim_segment` (SCD 2), crash facts, Vélo'v facts.

A year that fails does not stop the other years; the run then ends failed.
Still placeholders (`EmptyOperator`): the OSM and BAAC downloads (files added by hand), parking,
pumps, Criter, slopes, the index and the map export.

Re-running overwrites the files and the crash measures of each year: no duplicates.
"""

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


WAREHOUSE_DIMENSIONS = ("load_dim_date", "load_dim_infrastructure", "load_dim_segment")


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
    doc_md=__doc__,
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
        download_osm = placeholder("download_osm_pbf",
                                   "weekly download of the Geofabrik Rhône-Alpes extract into Data/Map")
        download_baac = placeholder("download_baac_csv",
                                    "yearly download of the 4 BAAC csv files (data.gouv.fr) into Data/BAAC")
        ingest_grandlyon = python_step("download_layers", runner="grandlyon", task_id="ingest_grandlyon_wfs")
        ingest_velov = python_step("download_stations", runner="velov", task_id="ingest_velov_stations")
        ingest_services = placeholder("ingest_grandlyon_services", "bike parking and pumps from data.grandlyon.com (WFS)")
        ingest_criter = placeholder("ingest_criter", "yearly Criter car counts")
        ingest_terrain = placeholder("ingest_terrain", "elevations of the streets (slopes)")

    # ------------------------------------------------------------------ OSM street reference
    build_osm_reference = python_step("build_osm_reference")

    # ------------------------------------------------------------------ gold star schema in Postgres
    with TaskGroup("warehouse", tooltip="Gold star schema (PostgreSQL): schema and dimensions"):
        create_schema = python_step("create_schema", runner="warehouse")
        dimensions = [python_step(step, runner="warehouse") for step in WAREHOUSE_DIMENSIONS]
        load_dim_segment = dimensions[-1]
        load_fact_velov = python_step("load_fact_velov", runner="warehouse")
        create_schema >> dimensions
        [dimensions[0], load_dim_segment] >> load_fact_velov  # dim_date + dim_segment (no infrastructure)

    # ------------------------------------------------------------------ BAAC, one group per year
    load_fact_crashes = []
    for year in YEARS:
        with TaskGroup(f"baac_{year}", tooltip=f"BAAC {year}: csv -> cyclist crashes -> JSON -> warehouse"):
            tasks = [python_step(step, year=year) for step in BAAC_STEPS]
            tasks.append(python_step("load_fact_crashes", runner="warehouse", year=year))
            for upstream, downstream in zip(tasks, tasks[1:]):
                upstream >> downstream
        check_files, filter_grand_lyon, load_year = tasks[0], tasks[BAAC_STEPS.index("filter_grand_lyon")], tasks[-1]
        download_baac >> check_files
        build_osm_reference >> filter_grand_lyon
        dimensions >> load_year
        load_fact_crashes.append(load_year)

    # ------------------------------------------------------------------ other sources -> staging
    with TaskGroup("grandlyon", tooltip="Cycle lanes -> OSM streets"):
        grandlyon = [python_step(step, runner="grandlyon") for step in ("stage_lanes", "match_lanes", "quality_checks")]
        for upstream, downstream in zip(grandlyon, grandlyon[1:]):
            upstream >> downstream

    with TaskGroup("velov", tooltip="Vélo'v polls -> station days -> OSM streets"):
        velov = [python_step(step, runner="velov") for step in ("station_days", "match_stations", "quality_checks")]
        for upstream, downstream in zip(velov, velov[1:]):
            upstream >> downstream

    load_services = placeholder("load_services", "parking, pumps and Criter flows of every OSM street")
    load_terrain = placeholder("load_terrain", "average and max gradient of every OSM street")

    # ------------------------------------------------------------------ index (mocks)
    load_fact_index = placeholder("load_fact_index", "index components and bikeability_index of every segment "
                                                     "(infra from staging/grandlyon/segment_lanes.parquet)")
    export_map = placeholder("export_map", "files of the web map")
    load_fact_index >> export_map

    # ------------------------------------------------------------------ dependencies
    start >> [download_osm, download_baac, ingest_grandlyon, ingest_velov, ingest_services, ingest_criter,
              ingest_terrain, create_schema]
    download_osm >> build_osm_reference >> load_dim_segment
    ingest_grandlyon >> grandlyon[0]
    build_osm_reference >> [grandlyon[1], velov[1]]
    [ingest_services, ingest_criter] >> load_services
    ingest_terrain >> load_terrain
    ingest_velov >> velov[0]
    velov[-1] >> load_fact_velov
    dimensions >> load_fact_index
    [*load_fact_crashes, grandlyon[-1], velov[-1], load_services, load_terrain] >> load_fact_index
