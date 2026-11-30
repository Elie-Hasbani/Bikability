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
| Bronze layer (PostgreSQL, Python) | Copies the staged files of each source into the `bronze` schema: OSM segments per extract, crashes per BAAC year, Vélo'v station days, Grand Lyon lanes. |
| Silver and gold layers (dbt) | `dbt build`, the last task of the DAG: silver views, the segment history (dbt snapshot, SCD 2), the gold star schema `dim_date`, `dim_infrastructure`, `dim_segment`, `fact_segment_bikeability` (crash measures) and `fact_segment_velov`, then 80 tests. |

Still placeholders (`EmptyOperator`): the download of the OSM extract (put in `Data/Map` by
hand), bike parking, pumps, Criter counters and slopes. The index itself is
not computed yet (next dbt model).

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
  warehouse/                      bronze.py (bronze tables), dbt.py (runs dbt), seeds.py, load.py (command line)
dbt/                              dbt project: silver and gold models, snapshot, seeds, tests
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
  circulation routière"), **downloaded by the DAG** (task `ingestion.download_baac_csv`, or
  `python -m bikeability.baac.pipeline --step download_csv`): for each year 2021–2025, the 4 csv
  files in `Data/BAAC/`:
  `caract-YYYY.csv` (named `carcteristiques-YYYY.csv` in 2021 and 2022), `lieux-YYYY.csv`,
  `vehicules-YYYY.csv`, `usagers-YYYY.csv` (not the `vehicules-immatricule-*` files). The DAG
  processes every year from `BAAC_FIRST_YEAR` to `BAAC_LAST_YEAR`; a year whose 4 files are not
  all present fails (task `check_files`), the other years still run. The download reads the
  dataset through the data.gouv.fr API (`BAAC_DATASET_URL`), only fetches files that are missing
  or whose SHA-1 / size changed, and fails if a year of the range is not published.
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
   un-pause **velov_poll**, **velov_stations**,**bikeability_pipeline**, click **Trigger DAG** ▸ **Trigger**. on all three.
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

`bikeability_pipeline`, monthly, `catchup=False`, one active run at a time, 72 tasks. Solid boxes
are implemented, dashed boxes are mocks. Each year 2021–2025 has its own task group `baac_<year>`:
`check_files` fails when one of its 4 csv files is missing, which stops that year only (the run
then ends failed, the other years are processed).

```mermaid
flowchart LR
  start --> dl_osm[download_osm_pbf]:::mock --> osm[build_osm_reference]
  start --> dl_baac[download_baac_csv] --> c0
  subgraph year["baac_YYYY — one group per year 2021…2025"]
    c0[check_files] --> b1[ingest_csv] --> b2[filter_grand_lyon] --> b3[filter_bikes] --> b4[merge_tables]
    b4 --> b5[match_osm_streets] --> b6[assign_infra_code] --> b7[quality_checks] --> b8[export_json]
    b8 --> bc[load_bronze_crashes]
  end
  osm --> b2
  subgraph bronze
    w0[create_bronze] --> ws[load_bronze_segments]
  end
  start --> w0
  osm --> ws
  w0 --> bc
  subgraph grandlyon
    g0[stage_lanes] --> g1[match_lanes] --> g3[quality_checks] --> gb[load_bronze_grandlyon]
  end
  subgraph velov
    v0[station_days] --> v1[match_stations] --> v2[quality_checks] --> vb[load_bronze_velov]
  end
  start --> gl[ingest_grandlyon_wfs] --> g0
  start --> iv[ingest_velov_stations] --> v0
  osm --> g1 & v1
  w0 --> gb & vb
  start --> is[ingest_grandlyon_services]:::mock & ic[ingest_criter]:::mock --> ls[load_services]:::mock
  start --> it[ingest_terrain]:::mock --> lt[load_terrain]:::mock
  ws & bc & gb & vb & ls & lt --> dbt[dbt_build]
  classDef mock stroke-dasharray: 5 5
```

The last task, `dbt_build`, refreshes silver and gold and runs every dbt test: a failing test
fails the run.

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

The warehouse test creates and recreates the database `bikeability_test`, never `bikeability`:
it loads bronze from the sample data, runs `dbt build`, then does both again and checks that
nothing changed (no duplicates). Without `TEST_DWH=1` it is skipped.

## Warehouse: bronze (Python), silver and gold (dbt)

Database `bikeability` in the `warehouse` service of the stack (PostgreSQL 16, host port
`WAREHOUSE_PORT` = 5440). PostGIS is not used: geometries are WKT text (EPSG:4326). Medallion
layers, one schema each:

| Schema | Built by | Content |
|---|---|---|
| `bronze` | Airflow, Python (`src/bikeability/warehouse/bronze.py`) | `osm_segments` (one row per OSM way and extract), `baac_crashes` (one row per crash, with the OSM way of its street), `velov_station_days`, `velov_station_segments`, `grandlyon_segment_lanes`. Each load replaces the slice it owns: an OSM extract, a BAAC year, the Vélo'v days, so a re-run never duplicates rows. |
| `silver` | dbt views (`dbt/models/silver/`) and seeds | `stg_osm_segments` (latest extract), `stg_crashes` (crashes on the cycling network), `stg_velov_segment_days` (stations within 300 m summed per way and day), `stg_grandlyon_lanes`; seeds `infrastructure_types` and `french_public_holidays`. |
| `snapshots` | dbt snapshot (`dbt/snapshots/snap_segments.yml`) | history of every OSM way (SCD 2, check strategy on the tracked attributes). |
| `gold` | dbt tables (`dbt/models/gold/`) | the star schema below. |

```bash
# command line, against the warehouse of the stack (DWH_* or WAREHOUSE_* variables of .env)
PYTHONPATH=src python -m bikeability.warehouse.load                      # bronze loads, then dbt build
PYTHONPATH=src python -m bikeability.warehouse.load --step dbt_build     # only dbt
PYTHONPATH=src python -m bikeability.warehouse.load --recreate           # drop bronze, silver, snapshots, gold first
PYTHONPATH=src python -m bikeability.warehouse.seeds                     # rewrite dbt/seeds/*.csv from the Python definitions
```

In the Docker image dbt runs from its own virtualenv (`DBT_BIN`), and `dbt/profiles.yml` reads
the login from the `DWH_*` variables, which the task sets from the Airflow connection
`bikeability_dwh`. Lineage graph and documentation of the dbt project:

```bash
docker compose exec airflow-scheduler bash -c \
  '$DBT_BIN docs generate --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt'
# then open the generated site (dbt/target/) with `dbt docs serve`
```

```mermaid
flowchart LR
  subgraph bronze
    bo[osm_segments]
    bc[baac_crashes]
    bd[velov_station_days]
    bp[velov_station_segments]
    bg[grandlyon_segment_lanes]
  end
  subgraph silver
    so[stg_osm_segments]
    sc[stg_crashes]
    sv[stg_velov_segment_days]
    sg[stg_grandlyon_lanes]
    si[(infrastructure_types)]
    sh[(french_public_holidays)]
  end
  subgraph gold
    dd[dim_date]
    di[dim_infrastructure]
    ds[dim_segment]
    fb[fact_segment_bikeability]
    fv[fact_segment_velov]
  end
  bo --> so --> snap[(snap_segments)] --> ds
  bc --> sc
  bd & bp --> sv
  bg --> sg
  sh & sc --> dd
  si --> di
  sc & dd & ds & di --> fb
  sv & dd & ds --> fv
```

Changes from the Project 1 model: `dim_period` is replaced by `dim_date` (grain: the day),
`dim_area` is dropped, the Vélo'v measures move to their own fact table, which has no
infrastructure dimension, and the index columns are not built yet.

```mermaid
erDiagram
  dim_date ||--o{ fact_segment_bikeability : date_key
  dim_segment ||--o{ fact_segment_bikeability : segment_key
  dim_infrastructure ||--o{ fact_segment_bikeability : infra_key
  dim_date ||--o{ fact_segment_velov : date_key
  dim_segment ||--o{ fact_segment_velov : segment_key
  fact_segment_bikeability {
    int date_key FK
    bigint segment_key FK
    smallint infra_key FK
    smallint crash_year
    int crash_count
    int crash_severe_count
    numeric crash_rate_per_km
  }
  fact_segment_velov {
    int date_key FK
    bigint segment_key FK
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

| Gold model | Content | Materialization |
|---|---|---|
| `dim_date` | one row per day, 2019-01-01 → 31 Dec of the current year (or of the latest BAAC year): year, quarter, month (+ French name), ISO week, day of week (+ name), weekend, French public holidays | table |
| `dim_infrastructure` | the 7 `infra_code` + `N/A` (key 0): labels, `is_separated`, `protection_score`, OSM rule, `grandlyon_values` (the Grand Lyon lane types mapped to the code) | table, from the seed |
| `dim_segment` | every version of every street segment (OSM way) of the Métropole: name, highway class, ref, surface, maxspeed (km/h), lit, oneway, cycleway tags, bicycle access, `osm_infra_code`, length, WKT geometry | table, from the snapshot (SCD 2, below) |
| `fact_segment_bikeability` | grain segment × day × infrastructure: crash count, severe crashes, crash rate per km | incremental, delete+insert per `crash_year` |
| `fact_segment_velov` | grain segment × day: Vélo'v stations within 300 m, average bikes and docks, estimated daily departures | incremental, delete+insert per `date_key` |

**Incremental facts.** Each fact keeps the `loaded_at` of its bronze rows. A build only
recomputes the BAAC years (or Vélo'v days) reloaded in bronze since the last build, and replaces
each of them as a whole, so a reload never duplicates rows or leaves stale ones
(`dbt build --full-refresh` rebuilds everything). Indexes on the keys come from the dbt configs.

**`dim_segment` (SCD 2).** Snapshot date = date of the OSM extract (`rhone-alpes-261102` →
2026-11-02). The dbt snapshot compares the tracked attributes (name, class, ref, surface,
maxspeed, lit, oneway, cycleway, bicycle, `osm_infra_code`) of the latest extract with the current
versions: a change closes the current version (`valid_to` = new extract − 1 day) and opens a new
one; a way that disappears is closed the day before the first extract without it. Geometry and
length of the current version are overwritten (type 1). The versions of the first extract start
at 1900-01-01 so that older facts find their segment. `segment_key` is a hash of the snapshot
row id, stable from one build to the next. Checked on a test database with a second extract
containing a renamed street and a removed way.

**Crash facts.** The bronze load (`baac_<year>.load_bronze_crashes`) attaches each crash to an OSM
way: the crash road (JSON) and the OSM street names are compared after normalisation (case,
accents, punctuation), and the crash goes to the segment of its street nearest to the crash
location (location and severity looked up by `num_acc` in the staging file of the same run; the
load stops if road, date or `infra_code` disagree). dbt then joins the crash to the version of
that way valid on the crash date. In 2025 the median distance crash → segment is 2.4 m. A crash
whose street is not in the OSM layer happened off the cycling network (A42 motorway in 2021,
Montée de la Rochette, tagged `bicycle=no`, in 2022 and 2023): it stays in bronze and the dbt test
`warn_crashes_off_network` reports it as a warning. `crash_severe_count` counts crashes with a
cyclist killed or hospitalised; `crash_rate_per_km` = crashes / segment length, not additive.

**dbt tests** (80 nodes run by `dbt build`, models and seeds included): `unique` / `not_null` on
every key, `relationships` from the facts to the dimensions and from silver to the seeds,
`accepted_values` on the infrastructure codes and the day of week, and singular tests in
`dbt/tests/`: fact grains, every silver crash counted once in gold, 0 ≤ severe ≤ crashes, one
current version per OSM way.

**Grand Lyon lanes on the streets** (task `grandlyon.match_lanes`, file
`Data/staging/grandlyon/segment_lanes.parquet`). A built lane is attached to an OSM street when it
covers at least half of the street within 10 m and runs in the same direction (within 20°); with
several lanes the most protective type wins. The file gives, per street, the Grand Lyon code, the
OSM code and whether they agree. It is loaded into `bronze.grandlyon_segment_lanes` and cleaned in
`silver.stg_grandlyon_lanes`, ready for the index model.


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
