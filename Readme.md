# Bikeability index of Lyon — data pipelines

IF5OT7 Data Engineering, Project 2 (INSA Lyon). One Airflow DAG builds the data of the
bikeability index of the Métropole de Lyon. The repository is self-contained: `docker compose`
starts Airflow, the OLAP warehouse (PostgreSQL) and pgAdmin (see **Quick start**).

Implemented so far:

| Part | What it does |
|---|---|
| OSM street reference | Reads the regional `.osm.pbf` (the street-name reference, never modified) and caches the Métropole de Lyon boundary and every bike-relevant street. |
| BAAC road crashes | For every year 2021–2025: BAAC csv files → cyclist crashes of the Grand Lyon, attached to an OSM street, with the infrastructure where the crash happened (`infra_code`), quality-checked, exported as a JSON document grouped by OSM road name. |
| Grand Lyon cycle lanes | Lanes from the Grand Lyon WFS in the `infra_code` vocabulary, matched to the OSM streets. |
| Vélo'v | GBFS polled every 15 min (DAG `velov_poll`), daily statistics per station, stations matched to the streets within 300 m. |
| Gold star schema (PostgreSQL) | Creates the star schema and loads `dim_date`, `dim_infrastructure`, `dim_segment` (SCD 2), the crash measures of `fact_segment_bikeability` and `fact_segment_velov`. |

Still placeholders (`EmptyOperator`): the downloads of the OSM extract and of the BAAC csv files
(put in `Data/` by hand), bike parking, pumps, Criter counters, slopes, the index components of
`fact_segment_bikeability` and the map export.

## Repository layout

```
dags/bikeability_pipeline.py      Airflow DAG (real tasks + mocks)
dags/velov_poll.py                Vélo'v polls (every 15 min) and station list (daily)
src/bikeability/
  config.py                       paths and parameters (environment variables / DAG params)
  osm_reference.py                boundary + streets read from the .osm.pbf (shared by all sources)
  street_names.py                 normalisation and fuzzy comparison of French street names
  infrastructure.py               infra_code vocabulary + OSM tag rule
  io_utils.py                     atomic file writes
  http.py                         JSON requests with retries
  baac/                           BAAC pipeline, one module per step (pipeline.py runs them)
  grandlyon/                      Grand Lyon cycle lanes -> streets (pipeline.py runs them)
  velov/                          Vélo'v GBFS polls -> station days -> streets
  warehouse/                      gold star schema: DDL (schema.py), one loader per table (load.py runs them)
tests/                            pytest, synthetic sample data in tests/data/
Data/
  BAAC/                           raw BAAC csv files, 4 per year 2021-2025 (caract, lieux, vehicules, usagers)
  Map/                            OpenStreetMap extract (rhone-alpes-YYMMDD.osm.pbf)
  GrandLyon/, Velov/              raw downloads (generated, not in git)
  staging/                        intermediate files (generated, safe to delete)
  output/baac/                    final JSON, data-quality report (generated)
Dockerfile, docker-compose.yml    the stack: Airflow 3.1 + OLAP warehouse (PostgreSQL 16) + pgAdmin
docker/pgadmin/servers.json       the warehouse, pre-registered in pgAdmin
.env.example                      settings and secrets of the stack (copy to .env)
requirements.txt                  Python libraries (pinned to the Airflow 3.1.0 constraints)
```

## Input data

* **BAAC** (ONISR, data.gouv.fr, "Bases de données annuelles des accidents corporels de la
  circulation routière"): for each year 2021–2025, the 4 csv files in `Data/BAAC/`:
  `caract-YYYY.csv` (named `carcteristiques-YYYY.csv` in 2021 and 2022), `lieux-YYYY.csv`,
  `vehicules-YYYY.csv`, `usagers-YYYY.csv` (not the `vehicules-immatricule-*` files). The DAG
  processes every year from `BAAC_FIRST_YEAR` to `BAAC_LAST_YEAR`; a year whose 4 files are not
  all present fails (task `check_files`), the other years still run.
* **OpenStreetMap**: the Geofabrik Rhône-Alpes extract in `Data/Map/`
  (<https://download.geofabrik.de/europe/france/rhone-alpes-latest.osm.pbf>, ≈ 530 MB, not in git).
  The most recent `*.osm.pbf` of the folder is used unless `OSM_PBF_FILE` names another one.
* **Grand Lyon** (data.grandlyon.com WFS, downloaded by the DAG): `metropole-de-lyon:pvo_patrimoine_voirie.pvoamenagementcyclable`
  (cycle lanes, layer names in `config.GRANDLYON_LAYERS`).
* **Vélo'v** (GBFS, downloaded by `velov_poll` / `velov_stations`): history only starts with the first poll.

## Quick start (Docker): everything to launch

Prerequisites: Docker Desktop running (on Windows/WSL: *Settings ▸ Resources ▸ WSL integration*
enabled for your distribution), the data files of **Input data** in `Data/`.

**Once** (from the repository root):

```bash
cp .env.example .env                 # 1. settings; edit AIRFLOW_UID (= `id -u`) and the secrets
mkdir -p logs config plugins         # 2. Airflow runtime folders
docker compose build                 # 3. Airflow 3.1 image + requirements.txt (a few minutes)
docker compose up airflow-init       # 4. Airflow database and admin user (ends with "exited with code 0")
```

**Every time:**

```bash
docker compose up -d                 # 5. start Airflow, the warehouse and pgAdmin
```

6. Open the Airflow UI <http://localhost:8088> (login `airflow` / `airflow`, see `.env`),
   un-pause **bikeability_pipeline**, click **Trigger DAG** ▸ **Trigger**. The run processes
   2021 to 2025 (≈ 5 min, the first run also reads the `.osm.pbf`).
   From the command line instead:
   `docker compose exec airflow-scheduler airflow dags unpause bikeability_pipeline`, then
   `docker compose exec airflow-scheduler airflow dags trigger bikeability_pipeline`.
7. Results: JSON files in `Data/output/baac/`; star schema in the warehouse, database
   `bikeability`, schema `gold`: pgAdmin <http://localhost:5070> (login from `.env`; the server
   "Bikeability warehouse" is pre-registered, its password is `WAREHOUSE_PASSWORD`), or
   `docker compose exec warehouse psql -U bikeability -d bikeability`.

Stop with `docker compose down` (data kept); `docker compose down -v` also deletes the Airflow
history and the warehouse.

| Service | Role | Host port |
|---|---|---|
| `airflow-apiserver` | Airflow UI and API | `AIRFLOW_PORT` (8088) |
| `airflow-scheduler` | schedules and runs the tasks (LocalExecutor, 8 at a time) | – |
| `airflow-dag-processor`, `airflow-triggerer` | parse the DAG file, deferred tasks | – |
| `airflow-db` | PostgreSQL, Airflow metadata | – |
| `warehouse` | PostgreSQL, OLAP warehouse (`bikeability.gold`) | `WAREHOUSE_PORT` (5440) |
| `pgadmin` | web UI of the warehouse | `PGADMIN_PORT` (5070) |

The warehouse tasks connect through the Airflow connection `bikeability_dwh`, defined by the
stack from the `WAREHOUSE_*` variables of `.env` (no manual set-up).

### Troubleshooting

* **Tasks failed right after a restart, with an almost empty log** (it stops after "Filling up
  the DagBag"): the Airflow API ran out of metadata-database connections (`QueuePool limit ...
  reached` in `docker compose logs airflow-apiserver`). The stack now allows more connections and
  runs at most 8 tasks at a time, and every task is retried once; clear the failed tasks or
  trigger the DAG again.
* **pgAdmin or another UI does not open in the browser**: check the port in `.env`; browsers
  refuse some ports (5060, 5061, 6000: `ERR_UNSAFE_PORT`). `docker compose ps` shows the
  published ports.
* **A year fails at `check_files`**: one of its 4 csv files is missing in `Data/BAAC/`; the task
  log names it.

## Run without Airflow (command line)

Python 3.12, from the repository root (the warehouse of the stack must be up for the second command):

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

PYTHONPATH=src python -m bikeability.baac.pipeline                  # BAAC, every year 2021-2025
PYTHONPATH=src python -m bikeability.baac.pipeline --year 2024      # one year (repeatable)
PYTHONPATH=src python -m bikeability.grandlyon.pipeline             # Grand Lyon lanes -> streets
PYTHONPATH=src python -m bikeability.velov.pipeline                 # Vélo'v polls -> station days -> streets
PYTHONPATH=src python -m bikeability.velov.pipeline --step poll_status   # one poll
PYTHONPATH=src python -m bikeability.warehouse.load                 # schema, dimensions, facts
TEST_DWH=1 DWH_DB=bikeability_test PYTHONPATH=src pytest tests       # tests (the warehouse one needs a scratch database)
```

The first run reads the `.osm.pbf` (≈ 100 s); later runs reuse the cache in `Data/staging/osm/`.
On the command line the warehouse is reached on `localhost:WAREHOUSE_PORT` with the login of
`.env`.

### Add or change years

* Add the 4 csv files of the year to `Data/BAAC/`, set `BAAC_FIRST_YEAR` / `BAAC_LAST_YEAR` in
  `.env`, then `docker compose up -d` (the DAG gets one task group per year).
* Each year writes its own files (`Data/staging/baac/<year>/`, `..._<year>.json`) and replaces
  only its own crash measures in the fact table: re-running never duplicates rows.

### Parameters

| Environment variable | DAG param | Default | Meaning |
|---|---|---|---|
| `BIKEABILITY_DATA_DIR` | – | `<repo>/Data` (`/opt/airflow/data` in the stack) | data folder |
| `BAAC_FIRST_YEAR`, `BAAC_LAST_YEAR` | – | 2021, 2025 | BAAC vintages processed (one task group per year) |
| `OSM_PBF_FILE` | `osm_pbf_file` | newest `*.osm.pbf` | OSM extract in `Data/Map` |
| – | `intersection_radius_m` | 15 | circle drawn around crashes at an intersection |
| – | `max_snap_distance_m` | 50 | beyond it, a crash stays unmatched |
| – | `name_search_radius_m` | 500 | unnamed OSM segment: radius searched for the OSM street named like the address |
| – | `name_match_threshold` | 80 | minimum street-name similarity (0–100) |
| – | `min_match_rate` | 0.9 | quality gate on the share of matched crashes |
| – | `use_osm_infra_fallback` | true | OSM tags give the `infra_code` when BAAC cannot |
| – | `force_osm_rebuild` | false | rebuild the OSM cache |

The same parameters exist as command-line flags (`python -m bikeability.baac.pipeline --help`).

Warehouse connection: in Airflow, the connection `bikeability_dwh` (name set by `DWH_CONN_ID`);
on the command line, `localhost:WAREHOUSE_PORT` with the `WAREHOUSE_*` login of `.env`, unless
`DWH_HOST`, `DWH_PORT`, `DWH_DB`, `DWH_SCHEMA`, `DWH_USER`, `DWH_PASSWORD` are set.
`DATE_DIM_START_YEAR` (2019) sets the first day of `dim_date`.

## The Airflow DAG

`bikeability_pipeline`, monthly, `catchup=False`, one active run at a time, 74 tasks. Solid boxes
are implemented, dashed boxes are mocks. Each year 2021–2025 has its own task group `baac_<year>`:
`check_files` fails when one of its 4 csv files is missing, which stops that year only (the run
then ends failed, the other years are processed).

```mermaid
flowchart LR
  start --> dl_osm[download_osm_pbf]:::mock --> osm[build_osm_reference]
  start --> dl_baac[download_baac_csv]:::mock --> c0
  subgraph year["baac_YYYY — one group per year 2021…2025"]
    c0[check_files] --> b1[ingest_csv] --> b2[filter_grand_lyon] --> b3[filter_bikes] --> b4[merge_tables]
    b4 --> b5[match_osm_streets] --> b6[assign_infra_code] --> b7[quality_checks] --> b8[export_json]
    b8 --> wf[load_fact_crashes]
  end
  osm --> b2
  subgraph warehouse
    w0[create_schema] --> wd[load_dim_date] & wi[load_dim_infrastructure] & ws[load_dim_segment]
    wd & ws --> wv[load_fact_velov]
  end
  start --> w0
  osm --> ws
  wd & wi & ws --> wf
  subgraph grandlyon
    g0[stage_lanes] --> g1[match_lanes] --> g3[quality_checks]
  end
  subgraph velov
    v0[station_days] --> v1[match_stations] --> v2[quality_checks]
  end
  start --> gl[ingest_grandlyon_wfs] --> g0
  start --> iv[ingest_velov_stations] --> v0
  osm --> g1 & v1
  v2 --> wv
  start --> is[ingest_grandlyon_services]:::mock & ic[ingest_criter]:::mock --> ls[load_services]:::mock
  start --> it[ingest_terrain]:::mock --> lt[load_terrain]:::mock
  wf & g3 & v2 & ls & lt & wd & wi & ws --> fi[load_fact_index]:::mock --> ex[export_map]:::mock
  classDef mock stroke-dasharray: 5 5
```

The Vélo'v statuses come from a second DAG, `velov_poll` (every 15 minutes, one JSONL line per
station and poll in `Data/Velov/status/`), and the station list from `velov_stations` (daily).
`station_days` turns the polls of every complete day into one row per station and day.

Steps pass data through Parquet files in `Data/staging/baac/<year>/`. Every file is written
to a temporary name and then renamed, and a run of a given year overwrites the files of that
year: re-running the DAG never duplicates rows (identical output, checked).

## BAAC pipeline

| Step | Output |
|---|---|
| `check_files` | the 4 csv files of the year are in `Data/BAAC/`, otherwise the year fails (error naming the missing files) |
| `ingest_csv` | the 4 csv files typed (ids without spaces, decimal commas, broken header of `vehicules`, "N/A") |
| `filter_grand_lyon` | crashes whose lat/long fall inside the Métropole de Lyon polygon (OSM relation 4850450, `ref:INSEE=69M`); dep-69 crashes without coordinates are listed in the quality report (`rejects`) |
| `filter_bikes` | crashes involving a bicycle (`catv` 01) or an e-bike (`catv` 80) |
| `merge_tables` | one row per cyclist (driver or passenger of a bike): crash, place, bike and cyclist columns |
| `match_osm_streets` | OSM segment and OSM street name of each crash |
| `assign_infra_code` | infrastructure on which the crash happened |
| `quality_checks` | report `bike_crashes_grand_lyon_<year>_quality.json`; a failed blocking check stops the DAG |
| `export_json` | `bike_crashes_grand_lyon_<year>.json` (see Output) |

**`lieux` rows.** `lieux` has one row per road of the crash location (two at a crossroads). The
row kept is the one whose road name (`voie`) best matches the crash address (`adr`); all the
names are kept in `voies_baac`.

**Street matching** (Lambert-93, metres). Candidate ways are the bike-relevant OSM highways
(no motorways, sidewalks, crossings, steps, parking aisles, driveways, `bicycle=no`).

* Not at an intersection (`int = 1`): the nearest way. If it carries another street name than
  the address while a way named like the address is within 15 m, that one is taken
  (`nearest_name_corrected`).
* At an intersection (`int ≠ 1`): all the ways within a 15 m circle, and the one whose name is
  the most similar to `adr` (`intersection_name`); without a convincing name, the nearest way of
  the circle (`intersection_nearest`), then the nearest within 50 m (`nearest_fallback`).
* Names are compared after normalisation (accents, abbreviations such as `R`/`AV`/`BD`, house
  numbers, articles, word order: `JAURES JEAN  BD` = `Boulevard Jean Jaurès`), road numbers too
  (`Route Départementale 306` = `D 306`). Without `adr`, the `lieux` road names are used.
* `road_name` is the street name used in the output. OSM names are the normalised reference, so
  it always comes from the `.osm.pbf` when possible (`road_name_source`):
  1. `osm_matched_way`: the name of the matched segment;
  2. `osm_address_street`: the segment has no name (cycle track, slip road, service road): the
     OSM way named like the crash address within 500 m;
  3. `osm_nearest_street`: else the nearest named OSM street (service roads excluded) within 50 m;
  4. `baac_adr` / `baac_voie`: only when OSM gives nothing, the BAAC address without house
     number, else the `lieux` road name.

**`infra_code`.** Seven types, plus `N/A` when the infrastructure cannot be determined:

| Code | Infrastructure | Separated from cars |
|---|---|---|
| `TRACK` | piste cyclable | yes |
| `SHARED_PATH` | voie verte, aire piétonne, chemin partagé | yes |
| `LANE` | bande cyclable | no |
| `BUS_LANE` | couloir bus ouvert aux vélos | no |
| `CONTRAFLOW` | double sens cyclable | no |
| `CALM_STREET` | circulation apaisée ≤ 30 km/h (zone 30, zone de rencontre) | no |
| `MIXED_TRAFFIC` | circulation générale > 30 km/h, pas d'aménagement | no |

BAAC rules, first match wins: `situ=5` (sur piste cyclable) → `TRACK` (`LANE` if `vosp=2`);
bike `manv` 7/8 (couloir bus) → `BUS_LANE`; `circ=1` and `manv=5` (contresens) → `CONTRAFLOW`;
`infra=6` (zone piétonne) → `SHARED_PATH`; `vosp` 1/2/3 → `TRACK`/`LANE`/`BUS_LANE`; `vosp=0`
→ `CALM_STREET` if `vma ≤ 30`, else `MIXED_TRAFFIC`. When these fields are not filled in, the
OSM tags of the matched way are used (`infra_source = OSM`), otherwise `N/A`. `infra_rule`
records the rule applied.

The code is computed per bike, and the output needs one per crash (`crash_infra_code`). The street
fields are the same for every bike of a crash; only the manoeuvre rules (`manv`: bus lane,
contraflow) can differ, and being the most specific they win; otherwise the first bike's code is
kept. In 2025 this concerns one crash (LANE / CONTRAFLOW → CONTRAFLOW).

**Quality checks.** Blocking: `Num_Acc` unique, output key unique, every `id_vehicule` of
`usagers` exists in `vehicules`, coordinates inside the Métropole, only bikes, `grav` domain,
match rate ≥ 90 %, every crash has a road name. Reported only: dep-69 crashes without
coordinates, birth years, crashes declared outside dep 69, street-name agreement BAAC/OSM, share
of road names taken from OSM (≥ 95 %), `infra_code` coverage.

## Tests

`tests/` runs on synthetic data (`tests/data/`, no download needed). Inside the stack:

```bash
docker compose up -d
docker compose exec -e TEST_DWH=1 -e DWH_HOST=warehouse -e DWH_PORT=5432 -e DWH_DB=bikeability_test \
  -e DWH_USER=<WAREHOUSE_USER> -e DWH_PASSWORD=<WAREHOUSE_PASSWORD> airflow-scheduler \
  bash -c "pip install -q pytest && python -m pytest -v -p no:cacheprovider /opt/airflow/tests"
```

The warehouse test creates and recreates the database `bikeability_test`, never `bikeability`.
Without `TEST_DWH=1` it is skipped.

## Gold star schema (PostgreSQL)

Database `bikeability`, schema `gold`, in the `warehouse` service of the stack (PostgreSQL 16,
host port `WAREHOUSE_PORT` = 5440). PostGIS is not used: geometries are WKT text (EPSG:4326).
DDL: `src/bikeability/warehouse/schema.py`.

```bash
PYTHONPATH=src python -m bikeability.warehouse.load                      # schema, dimensions, crashes 2021-2025 (≈ 20 s)
PYTHONPATH=src python -m bikeability.warehouse.load --step load_dim_segment
PYTHONPATH=src python -m bikeability.warehouse.load --recreate             # drop the schema first
```

Changes from the Project 1 model: `dim_period` is replaced by `dim_date` (grain: the day),
`dim_area` is dropped, and the Vélo'v measures move to their own fact table, which has no
infrastructure dimension.

```mermaid
erDiagram
  dim_date ||--o{ fact_segment_bikeability : date_key
  dim_segment ||--o{ fact_segment_bikeability : segment_key
  dim_infrastructure ||--o{ fact_segment_bikeability : infra_key
  dim_date ||--o{ fact_segment_velov : date_key
  dim_segment ||--o{ fact_segment_velov : segment_key
  fact_segment_bikeability {
    int date_key PK
    bigint segment_key PK
    smallint infra_key PK
    int crash_count
    int crash_severe_count
    numeric crash_rate_per_km
    numeric avg_gradient_pct
    numeric max_gradient_pct
    int car_daily_flow
    int bike_parking_spaces
    int pump_count
    boolean sources_agree
    numeric s_infra
    numeric s_safety
    numeric s_traffic
    numeric s_slope
    numeric s_services
    numeric bikeability_index
  }
  fact_segment_velov {
    int date_key PK
    bigint segment_key PK
    int velov_station_count
    numeric avg_bikes
    numeric avg_docks
    numeric avg_daily_departures
  }
  dim_segment {
    bigint segment_key PK
    bigint osm_way_id
    text street_name
    text highway_class
    text surface
    smallint maxspeed
    boolean lit
    boolean oneway
    text cycleway
    text osm_infra_code
    numeric length_m
    text geom_wkt
    date valid_from
    date valid_to
    boolean is_current
  }
  dim_date {
    int date_key PK
    date full_date
    smallint year
    smallint month
    smallint day_of_week
    boolean is_weekend
    boolean is_public_holiday
  }
  dim_infrastructure {
    smallint infra_key PK
    text infra_code
    text label_fr
    boolean is_separated
    numeric protection_score
    text osm_rule
    text_array grandlyon_values
  }
```

| Table | Content | Load |
|---|---|---|
| `dim_date` | one row per day, 2019-01-01 → 31 Dec of the current year: year, quarter, month (+ French name), ISO week, day of week (+ name), weekend, French public holidays | upsert |
| `dim_infrastructure` | the 7 `infra_code` + `N/A` (key 0): labels, `is_separated`, `protection_score`, OSM rule, `grandlyon_values` (the Grand Lyon lane types mapped to the code) | upsert, fixed keys |
| `dim_segment` | every street segment (OSM way) extracted for the Métropole de Lyon: name, highway class, ref, surface, maxspeed (km/h), lit, oneway, cycleway tags, bicycle access, `osm_infra_code` (OSM tag rule), length, WKT geometry | SCD 2 (below) |
| `fact_segment_bikeability` | grain segment × day × infrastructure. Crash measures from the BAAC JSON; the other measures and index components stay empty until their sources are loaded | reset the year's crash measures, upsert, delete empty rows |
| `fact_segment_velov` | grain segment × day: Vélo'v stations within 300 m, average bikes and docks, estimated daily departures | replace the days present in the staging |

**`dim_segment` (SCD 2).** Snapshot date = date of the OSM extract (`rhone-alpes-261102` →
2026-11-02). Tracked attributes (name, class, ref, surface, maxspeed, lit, oneway, cycleway,
bicycle, `osm_infra_code`) are hashed: when the hash changes in a newer extract, the current
version is closed (`valid_to` = snapshot − 1 day) and a new one starts at the snapshot. Ways that
disappear are closed the same way. Geometry and length are overwritten (type 1). The first load
starts at 1900-01-01 so that older facts find their segment; re-loading the same extract changes
nothing and an older extract is refused (all checked on a test schema).

**Crash facts** (task `baac_<year>.load_fact_crashes`, one per year). The JSON gives `num_acc`, road, `infra_code` and date. The link with the
warehouse is the street name: the JSON road and `dim_segment.street_name` are compared after
normalisation (case, accents, punctuation). A street has several segments: the crash goes to the
segment of its street, valid on the crash date (SCD 2), nearest to the crash location. The
location and the severity are not in the JSON: they are looked up by `num_acc` in the staging
file of the same run (the load stops if road, date or `infra_code` disagree, or if a street has
no segment). In 2025 the median distance crash → segment is 2.4 m; 3 crashes are far from their
address street (66, 185 and 391 m: the BAAC position is far from the street named in the address). A crash whose
street is not in `dim_segment` cannot get a segment: it happened off the cycling network (A42
motorway in 2021, Montée de la Rochette, tagged `bicycle=no`, in 2022 and 2023). It is reported
in the task summary and log, and not loaded (1 crash per year in 2021–2023).
`crash_severe_count` counts crashes with a cyclist killed or hospitalised; `crash_rate_per_km`
= crashes / segment length, not additive (recompute it from sums when aggregating).

**Grand Lyon lanes on the streets** (task `grandlyon.match_lanes`, file
`Data/staging/grandlyon/segment_lanes.parquet`). A built lane is attached to an OSM street when it
covers at least half of the street within 10 m and runs in the same direction (within 20°); with
several lanes the most protective type wins. The file gives, per street, the Grand Lyon code, the
OSM code and whether they agree. It is not in the warehouse yet: it feeds the infrastructure of
the index rows (`load_fact_index`, placeholder).

## Output: `Data/output/baac/bike_crashes_grand_lyon_<year>.json`

Cyclist crashes grouped by road (`road_name`, the OSM street name), one document per crash:

```json
{
  "Accidents": {
    "Avenue du Point du Jour": [
      {"num_acc": "202500024511", "infra_code": "LANE", "date": "2025-06-26"},
      {"num_acc": "202500024732", "infra_code": "LANE", "date": "2025-11-18"}
    ],
    "Avenue Jean Jaurès": [ ... ]
  }
}
```

| Field | Meaning |
|---|---|
| key under `Accidents` | OSM street name of the crashes (`road_name`, see Street matching); link with `dim_segment.street_name` in the warehouse |
| `num_acc` | BAAC crash identifier (string) |
| `infra_code` | infrastructure on which the crash happened (`crash_infra_code`) |
| `date` | crash date, `YYYY-MM-DD` |

Roads are sorted alphabetically (case and accents ignored), crashes by date. Every other column
(crash, place, bike, cyclist, OSM match, rules applied) stays in the staging file
`Data/staging/baac/<year>/06_cyclists_infra.parquet` (one row per cyclist, key
`(num_acc, id_vehicule, id_usager)`); BAAC codes keep their official values there.

## Results 2021–2025

One DAG run of the Docker stack (71 tasks, all successful; a second run left the warehouse
unchanged):

| Year | Crashes in the Métropole | Bike crashes (JSON) | Roads (JSON) | Matched to an OSM segment | Road name from OSM | Loaded in the warehouse (severe) |
|---|---|---|---|---|---|---|
| 2021 | 2 105 | 273 | 189 | 99.6 % | 99.6 % | 272 (38) |
| 2022 | 1 813 | 231 | 178 | 99.6 % | 99.6 % | 230 (32) |
| 2023 | 1 578 | 193 | 152 | 99.5 % | 99.5 % | 192 (38) |
| 2024 | 1 290 | 176 | 122 | 99.4 % | 100 % | 176 (34) |
| 2025 | 1 360 | 183 | 141 | 100 % | 100 % | 183 (35) |

The 3 crashes not loaded (2021–2023) happened off the cycling network: A42 motorway, Montée de
la Rochette (`bicycle=no`). Warehouse total: 1 053 crashes, 177 severe; `dim_segment` 57 043
segments, `dim_date` 2 922 days.

## Results for 2025 (detail)

| | |
|---|---|
| Crashes in France → inside the Métropole | 55 093 → 1 360 |
| Crashes involving a bike | 183 (193 bikes: 157 bicycles, 36 e-bikes) |
| Cyclists | 196: 1 killed, 35 hospitalised, 133 slightly injured, 27 unharmed |
| Crashes matched to an OSM street | 183 / 183, median distance 2.2 m |
| Street name agreement BAAC / OSM | 97 % of the matched crashes |
| Road name taken from the `.osm.pbf` | 183 / 183 (174 from the matched segment, 9 from the street named like the address); no BAAC fallback needed |
| Output JSON | 141 roads, 183 crashes (most: Cours Émile Zola 9, Cours Gambetta 5, Avenue Jean Jaurès 5) |
| `infra_code` (crashes) | LANE 75, CALM_STREET 29, TRACK 28, MIXED_TRAFFIC 22, BUS_LANE 21, CONTRAFLOW 6, SHARED_PATH 2 (all from BAAC fields) |
| Gold schema | `dim_date` 2 922 days, `dim_infrastructure` 8 rows, `dim_segment` 57 043 segments (31 427 named), `fact_segment_bikeability` 183 rows = 183 crashes (35 severe) on 175 named segments of 141 streets |
