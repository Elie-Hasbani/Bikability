# Testing the bikeability pipelines

Instructions for running the tests. Repository root = the folder
holding `docker-compose.yml`; branch `bikeability`.

Scope of the branch (Person B): Grand Lyon cycle lanes and Vélo'v, on top of Elie's OSM + BAAC
pipeline and warehouse. Parking, pumps, Criter, slopes, the index and the map are placeholders
(`EmptyOperator`) in the DAG: there is nothing to test for them yet.

Rules for the run:

* Do not change the code to make a test pass. If something fails, stop at that step and report
  the command, the error and your reading of the cause.
* Do not commit and do not push.
* Never run the tests against the database `bikeability`: the warehouse test drops and recreates
  its schema. Use `bikeability_test`.
* Write the results to `tests/RESULTS.md` (not committed) with one section per step below.

## 0. Prerequisites

* Docker Desktop running.
* `.env` at the root (copy `.env.example`), with `AIRFLOW_UID`, `AIRFLOW_API_AUTH_JWT_SECRET` and
  `WAREHOUSE_PASSWORD` set. Read `WAREHOUSE_USER` / `WAREHOUSE_PASSWORD` from it for the commands below.
* The stack built and started:

```bash
mkdir -p logs config plugins
docker compose build
docker compose up airflow-init        # first time only, ends with "exited with code 0"
docker compose up -d
docker compose ps                     # warehouse "healthy", airflow-scheduler "Up"
```

All commands below run inside the `airflow-scheduler` container, which has the pinned libraries
(`requirements.txt`) and sees `src/`, `dags/`, `tests/` and `Data/`. Shortcut used below:

```bash
RUN="docker compose exec -e TEST_DWH=1 -e TEST_MONGO=1 -e DWH_HOST=warehouse -e DWH_PORT=5432 -e DWH_DB=bikeability_test -e DWH_USER=<WAREHOUSE_USER> -e DWH_PASSWORD=<WAREHOUSE_PASSWORD> airflow-scheduler"
```

(On Windows PowerShell, write the full command each time instead of `$RUN`.)

## 1. Unit and end-to-end tests on synthetic data (no download)

```bash
$RUN bash -c "pip install -q pytest && cd /opt/airflow && python -m pytest -v -p no:cacheprovider tests"
```

Expected: 8 passed (the MongoDB test needs `TEST_MONGO=1`, set in `$RUN`).

| Test | Checks |
|---|---|
| `test_lane_types` | Grand Lyon lane types → `infra_code` (mapped, ignored, unmapped, empty) |
| `test_lane_matching_needs_coverage_and_direction` | a lane is attached only to the street it runs along (not to a crossing street or a parallel one 30 m away) |
| `test_most_protective_lane_wins` | track + painted lane on the same street → TRACK |
| `test_departures_from_bike_drops` | Vélo'v departures and % time full from consecutive polls |
| `test_closed_station_left_out` | readings of a station neither renting nor returning are not counted |
| `test_sources_end_to_end` | lanes staged, matched, checked; Vélo'v station days, matching, checks (synthetic files of `tests/data/`) |
| `test_warehouse_end_to_end` | bronze loads + `dbt build` (silver, snapshot, gold, dbt tests), run twice without duplicates, `grandlyon_values` filled |

Without `TEST_DWH=1` the warehouse test is skipped: it must run, not be skipped.

## 2. The DAG files load

```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags list | grep -E "bikeability_pipeline|velov_poll|velov_stations"
docker compose exec airflow-scheduler airflow tasks list bikeability_pipeline | wc -l
```

Expected: no import error, the 3 DAGs listed, 73 tasks (the last one is `dbt_build`).

## 3. Download the real data

The BAAC csv files 2021–2025 are already in `Data/BAAC/` (in git). The rest:

**OpenStreetMap** (≈ 530 MB). Keep a `-YYMMDD` date in the name: it is the SCD 2 snapshot date.

```bash
mkdir -p Data/Map
curl -L -o Data/Map/rhone-alpes-$(date +%y%m%d).osm.pbf https://download.geofabrik.de/europe/france/rhone-alpes-latest.osm.pbf
```

**Grand Lyon cycle lanes** (WFS, written to `Data/GrandLyon/lanes/lanes_<date>.geojson`):

```bash
docker compose exec airflow-scheduler python -m bikeability.grandlyon.pipeline --step download_layers
```

If the WFS answers with an error on the layer name, list the layers
(`https://data.grandlyon.com/geoserver/metropole-de-lyon/ows?SERVICE=WFS&REQUEST=GetCapabilities`),
look for the cycle-lane layer (`amenagementcyclable`) and report it; do not edit `config.py`.

**Vélo'v** (GBFS): the station list, then polls. Departures need consecutive polls less than
30 min apart on the same day, so poll at least 4 times, 5 min apart:

```bash
docker compose exec airflow-scheduler python -m bikeability.velov.pipeline --step download_stations
for i in 1 2 3 4; do docker compose exec airflow-scheduler python -m bikeability.velov.pipeline --step poll_status; sleep 300; done
```

Check: `Data/Velov/stations/stations_<date>.json` exists, and the polls are in MongoDB
(`docker compose exec mongo mongosh -u <MONGO_USER> -p <MONGO_PASSWORD> --authenticationDatabase admin
velov --eval 'db.station_status.countDocuments()'`), one document per poll.

## 4. Real-data run, command line

Same order as the DAG. The warehouse steps write to `bikeability_test` (variables of `$RUN`).

```bash
$RUN python -m bikeability.baac.pipeline                      # OSM reference (≈ 2 min the first time) + BAAC 2021-2025
$RUN python -m bikeability.grandlyon.pipeline --step stage_lanes --step match_lanes --step quality_checks
$RUN python -m bikeability.velov.pipeline --step station_days --step match_stations --step quality_checks
$RUN python -m bikeability.warehouse.load --recreate          # bronze loads, then dbt build (silver, gold, index, dbt tests)
```

Report the summary printed by each step, and:

* `Data/output/grandlyon/grandlyon_quality.json` and `Data/output/velov/velov_quality.json`:
  `failed_errors` must be empty; list the warnings with their values.
* Lanes: share of built lanes matched to a street (`built_lanes_matched`, ≥ 0.8 expected), share
  where OSM and Grand Lyon agree (`sources_agree`), unmapped lane types (`lane_types_mapped`).
* Vélo'v: number of stations (≈ 400+ expected), streets within 300 m of a station, share of readings from closed stations (`closed_share`).

Queries on the warehouse:

```bash
docker compose exec warehouse psql -U <WAREHOUSE_USER> -d bikeability_test -c "
SET search_path TO gold;
SELECT count(*) AS segments FROM dim_segment WHERE is_current;
SELECT infra_code, cardinality(grandlyon_values) AS grandlyon_types FROM dim_infrastructure ORDER BY infra_key;
SELECT sum(crash_count) AS crashes FROM fact_segment_bikeability;
SELECT count(*) AS rows, count(DISTINCT segment_key) AS segments, count(DISTINCT date_key) AS days,
       round(avg(avg_daily_departures), 1) AS avg_departures FROM fact_segment_velov;"
```

Expected: every infra code except `N/A` and `MIXED_TRAFFIC` has Grand Lyon types; Vélo'v rows on
the polled day(s); crashes ≈ the sum of the yearly BAAC summaries.

Spot check: pick 3 streets with a known cycle track in Lyon (e.g. Quai Claude Bernard, Rue
Garibaldi, Avenue Berthelot) in `Data/staging/grandlyon/segment_lanes.parquet` and report their
`gl_infra_code`, `osm_infra_code` and `sources_agree`:

```bash
$RUN python -c "
import pandas as pd, geopandas as gpd
from bikeability.config import Settings
from bikeability import osm_reference
s = Settings.from_env()
lanes = pd.read_parquet(s.source_staging_dir('grandlyon') / 'segment_lanes.parquet')
streets = osm_reference.load_streets(s)[['osm_way_id', 'name']]
m = lanes.merge(streets, on='osm_way_id')
print(m[m['name'].isin(['Quai Claude Bernard', 'Rue Garibaldi', 'Avenue Berthelot'])]
      .groupby(['name', 'gl_infra_code', 'osm_infra_code', 'sources_agree']).size())"
```

## 5. Real-data run, Airflow

```bash
docker compose exec airflow-scheduler airflow dags unpause velov_poll
docker compose exec airflow-scheduler airflow dags unpause bikeability_pipeline
docker compose exec airflow-scheduler airflow dags trigger bikeability_pipeline
```

Wait for the run to end (UI <http://localhost:8088> or
`airflow dags list-runs bikeability_pipeline`). Expected: every task successful (the placeholders
too, they do nothing). This run writes to the real database `bikeability`, which is intended.
Report the state of every failed task with the end of its log
(`logs/dag_id=bikeability_pipeline/...`). Then pause `velov_poll` again unless asked to keep it on.

## 6. Clean up

```bash
docker compose exec warehouse psql -U <WAREHOUSE_USER> -d postgres -c "DROP DATABASE IF EXISTS bikeability_test;"
```

Leave `Data/` as it is (downloads are git-ignored).
