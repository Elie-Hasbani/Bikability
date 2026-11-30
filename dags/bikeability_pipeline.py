"""
# Bikeability index of Lyon - main pipeline

One DAG for the whole project (Airflow 3). Implemented so far:

* **build_osm_reference** - Métropole de Lyon boundary + bike-relevant streets read from
  the regional `.osm.pbf` (the street-name reference, never modified), cached in `Data/staging/osm/`.
* **baac** - BAAC crash files → cyclist crashes of the Grand Lyon, matched to OSM streets,
  with an `infra_code`, checked, exported to `Data/output/baac/bike_crashes_grand_lyon_<year>.json`
  (crashes grouped by OSM road name).
* **warehouse** - gold star schema in PostgreSQL (`DWH_*` variables): `dim_date`,
  `dim_infrastructure`, `dim_segment` (SCD 2) and the crash measures of `fact_segment_bikeability`.

Every other task is a placeholder (`EmptyOperator`) for the parts not built yet
(other sources, Vélo'v facts, Postgres bronze loads, dbt models and tests).

**Parameters** (Trigger DAG ▸ form): `year` is the BAAC vintage (file version) to process.
Re-running a year overwrites its files: no duplicates.
"""

from __future__ import annotations

import os
import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param, TaskGroup

# Pipeline code: <repo>/src (mounted at /opt/airflow/src in Docker, which is also on PYTHONPATH).
SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if SRC_DIR.is_dir() and str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

BAAC_STEPS = (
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


def run_pipeline_step(step: str, runner: str = "baac", **context) -> dict:
    """Run one step of bikeability.baac.pipeline (runner "baac") or of
    bikeability.warehouse.load (runner "warehouse") with the params of this DAG run."""
    # Imported here so that parsing the DAG file stays fast (geopandas is only needed at run time).
    if runner == "warehouse":
        from bikeability.warehouse.load import run_step
    else:
        from bikeability.baac.pipeline import run_step

    return run_step(step, context["params"])


def python_step(step: str, runner: str = "baac", **kwargs) -> PythonOperator:
    return PythonOperator(task_id=step, python_callable=run_pipeline_step,
                          op_kwargs={"step": step, "runner": runner}, **kwargs)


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
    max_active_runs=1,  # runs of the same year write the same files
    default_args={"owner": "bikeability", "retries": 1, "retry_delay": timedelta(minutes=1)},
    params={
        "year": Param(int(os.environ.get("BAAC_YEAR", "2025")), type="integer", minimum=2019,
                      title="BAAC year", description="Vintage of the BAAC csv files to process (file version)."),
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
    tags=["bikeability", "baac", "osm"],
) as dag:
    start = EmptyOperator(task_id="start")

    # ------------------------------------------------------------------ landing zone (mocks)
    with TaskGroup("ingestion", tooltip="Download each source into the landing zone (Data/...)"):
        download_osm = placeholder("download_osm_pbf",
                                   "weekly download of the Geofabrik Rhône-Alpes extract into Data/Map")
        download_baac = placeholder("download_baac_csv",
                                    "yearly download of the 4 BAAC csv files (data.gouv.fr) into Data/BAAC")
        ingest_grandlyon = placeholder("ingest_grandlyon_wfs",
                                       "cycle lanes, bike parking and pumps from data.grandlyon.com (WFS)")
        export_velov = placeholder("export_velov_from_mongo",
                                   "Vélo'v GBFS snapshots stored in MongoDB by the 15-min poll_velov DAG")
        ingest_criter = placeholder("ingest_criter", "yearly Criter car counts")
        ingest_terrain = placeholder("ingest_terrain", "2023 terrain model (slopes), loaded once")

    # ------------------------------------------------------------------ OSM street reference (real)
    build_osm_reference = python_step("build_osm_reference")

    # ------------------------------------------------------------------ BAAC (real)
    with TaskGroup("baac", tooltip="BAAC csv -> cyclist crashes of the Grand Lyon matched to OSM streets"):
        baac_tasks = [python_step(step, retries=0) if step == "quality_checks" else python_step(step)
                      for step in BAAC_STEPS]
        for upstream, downstream in zip(baac_tasks, baac_tasks[1:]):
            upstream >> downstream
    ingest_csv, filter_grand_lyon, export_json = baac_tasks[0], baac_tasks[1], baac_tasks[-1]

    # ------------------------------------------------------------------ gold star schema in Postgres (real)
    with TaskGroup("warehouse", tooltip="Gold star schema (PostgreSQL): dimensions, then crash facts"):
        create_schema = python_step("create_schema", runner="warehouse")
        dimensions = [python_step(step, runner="warehouse") for step in WAREHOUSE_DIMENSIONS]
        load_dim_segment = dimensions[-1]
        load_fact_crashes = python_step("load_fact_crashes", runner="warehouse")
        load_fact_velov = placeholder("load_fact_velov", "Vélo'v measures per segment and day -> fact_segment_velov")
        create_schema >> dimensions >> load_fact_crashes
        [dimensions[0], load_dim_segment] >> load_fact_velov  # dim_date + dim_segment (no infrastructure)

    # ------------------------------------------------------------------ Postgres bronze (mocks)
    with TaskGroup("bronze", tooltip="Load each source into the Postgres bronze schema (Python)"):
        load_grandlyon = placeholder("load_grandlyon", "cycle lanes, parking, pumps -> bronze")
        load_velov = placeholder("load_velov", "Vélo'v snapshots -> bronze.velov_status")
        check_velov = placeholder("check_velov_capacity", "data quality: bikes + docks <= capacity")
        load_criter = placeholder("load_criter", "Criter counts -> bronze")
        load_terrain = placeholder("load_terrain", "slope per segment -> bronze")
        load_velov >> check_velov

    # ------------------------------------------------------------------ dbt silver / gold (mocks)
    with TaskGroup("dbt", tooltip="dbt models: silver (clean) then gold (star schema) and tests"):
        dbt_silver = placeholder("dbt_run_silver", "dbt run --select silver")
        dbt_gold = placeholder("dbt_run_gold", "dbt run --select gold (gradients, traffic, services, "
                                               "index components of fact_segment_bikeability)")
        dbt_test = placeholder("dbt_test", "dbt test")
        dbt_silver >> dbt_gold >> dbt_test

    # ------------------------------------------------------------------ dependencies
    start >> [download_osm, download_baac, ingest_grandlyon, export_velov, ingest_criter, ingest_terrain,
              create_schema]
    download_osm >> build_osm_reference >> [filter_grand_lyon, load_dim_segment]
    download_baac >> ingest_csv
    export_json >> load_fact_crashes
    ingest_grandlyon >> load_grandlyon
    export_velov >> load_velov
    check_velov >> load_fact_velov
    ingest_criter >> load_criter
    ingest_terrain >> load_terrain
    [load_fact_crashes, load_fact_velov, load_grandlyon, load_criter, load_terrain] >> dbt_silver
