# Bikeability index of Lyon — data pipelines

IF5OT7 Data Engineering, Project 2 (INSA Lyon). One Airflow DAG builds the data of the
bikeability index of the Métropole de Lyon. The repository is self-contained: `docker compose`
starts Airflow, the OLAP warehouse (PostgreSQL), MongoDB and pgAdmin (see **Quick start**).

Implemented so far:

| Part | What it does |
|---|---|
| OSM street reference | Reads the regional `.osm.pbf` (the street-name reference, never modified) and caches the Métropole de Lyon boundary and every bike-relevant street. |
| BAAC road crashes | For every year 2021–2025: BAAC csv files → cyclist crashes of the Grand Lyon, attached to an OSM street, with the infrastructure where the crash happened (`infra_code`), quality-checked, exported as a JSON document grouped by OSM road name. |
| Grand Lyon cycle lanes | Lanes from the Grand Lyon WFS in the `infra_code` vocabulary, matched to the OSM streets. |
| Vélo'v | GBFS polled every 15 min (DAG `velov_poll`) into MongoDB, one document per poll, exported to the bronze layer; daily statistics per station, stations matched to the streets within 300 m. |
| Bronze layer (PostgreSQL, Python) | Copies the staged files of each source into the `bronze` schema: OSM segments per extract, crashes per BAAC year, Vélo'v station days, Grand Lyon lanes. |
| Silver and gold layers (dbt) | `dbt build`, the last task of the DAG: silver views, the segment history (dbt snapshot, SCD 2), the gold star schema `dim_date`, `dim_infrastructure`, `dim_segment`, `fact_segment_bikeability` (crash measures) and `fact_segment_velov`, the bikeability index `segment_index`, then every dbt test. |

Still placeholders (`EmptyOperator`): the download of the OSM extract (put in `Data/Map` by
hand), bike parking, pumps, Criter counters and slopes. The index uses only the data loaded so
far (see **Bikeability index**).

## Architecture

```mermaid
flowchart LR
  subgraph sources["Sources"]
    baac[BAAC road crashes<br/>csv, data.gouv.fr]
    osm[OpenStreetMap<br/>Rhône-Alpes .osm.pbf]
    gl[Grand Lyon cycle lanes<br/>WFS API]
    gbfs[Vélo'v<br/>GBFS API]
  end

  subgraph airflow["Airflow 3.1 (Docker, LocalExecutor)"]
    poll[velov_poll DAG<br/>every 15 min]
    pipe[bikeability_pipeline DAG<br/>monthly: download, clean, match,<br/>quality checks, bronze loads]
    dbtb[dbt_build<br/>last task]
  end

  mongo[(MongoDB<br/>velov.station_status<br/>1 document per poll)]
  files[(Data/<br/>landing + Parquet staging)]

  subgraph pg["PostgreSQL warehouse"]
    bronze[(bronze<br/>raw tables)]
    silver[(silver<br/>dbt views + seeds)]
    snap[(snapshots<br/>SCD 2 segments)]
    gold[(gold<br/>star schema + segment_index)]
  end

  gbfs --> poll --> mongo
  baac & osm & gl --> pipe
  pipe <--> files
  mongo -- export --> pipe
  pipe --> bronze
  dbtb --> silver & snap & gold
  bronze --> silver --> snap --> gold
  gold --> out[dbt analyses<br/>Project 1 queries]
  gold --> pgadmin[pgAdmin]
```

| Layer | Tool | Where |
|---|---|---|
| Orchestration | Airflow 3.1 (two DAGs: `bikeability_pipeline` monthly, `velov_poll` every 15 min) | `dags/` |
| Landing | files in `Data/` (BAAC csv, OSM extract, Grand Lyon GeoJSON), MongoDB for the Vélo'v polls (semi-structured GBFS documents) | `Data/`, service `mongo` |
| Processing | Python (pandas, GeoPandas): cleaning, crash → street matching, lanes → streets, Vélo'v station days, data-quality checks | `src/bikeability/` |
| Bronze | PostgreSQL, loaded by Airflow tasks (Python) | schema `bronze` |
| Silver, gold | dbt (views, snapshot, tables, incremental facts, tests, docs) | `dbt/`, schemas `silver`, `snapshots`, `gold` |
| Serving | dbt analyses (business questions), pgAdmin | `dbt/analyses/` |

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
  velov/                          Vélo'v GBFS polls (MongoDB, store.py) -> station days -> streets
  warehouse/                      bronze.py (bronze tables), dbt.py (runs dbt), seeds.py, load.py (command line)
dbt/                              dbt project: silver and gold models, snapshot, seeds, tests, analyses
screenshots/                      dbt lineage graphs shown in this README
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
docker compose up -d                 # 5. start Airflow, the warehouse, MongoDB and pgAdmin
```

6. Open the Airflow UI <http://localhost:8088> (login `airflow` / `airflow`, see `.env`),
   un-pause **velov_poll**, **velov_stations**, click **Trigger DAG** ▸ **Trigger**. on all two. then run the bikability pipeline: `docker compose exec airflow-scheduler airflow dags trigger bikeability_pipeline`
   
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
| `mongo` | MongoDB 7, landing store of the Vélo'v polls (database `velov`) | `MONGO_PORT` (27018) |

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

`bikeability_pipeline`, monthly, `catchup=False`, one active run at a time, 73 tasks. Solid boxes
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
    w0 --> ex[export_velov_polls_mongo]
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
  v0 --> ex
  ws & ex & bc & gb & vb & ls & lt --> dbt[dbt_build]
  classDef mock stroke-dasharray: 5 5
```

The last task, `dbt_build`, refreshes silver and gold and runs every dbt test: a failing test
fails the run.

The Vélo'v statuses come from a second DAG, `velov_poll` (every 15 minutes, one MongoDB document
per poll, see **Vélo'v polls in MongoDB**), and the station list from `velov_stations` (daily).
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

## Vélo'v polls in MongoDB

The Vélo'v station status is semi-structured (a GBFS JSON document with a nested array of 467
stations), so its landing store is MongoDB: the DAG `velov_poll` (every 15 minutes) stores each
poll as received, one document per poll, in the collection `velov.station_status`:

```js
{"_id": "2026-11-30T18:48:41+00:00", "polled_at": ISODate("2026-11-30T18:48:41Z"),
 "payload": {"last_updated": 1796064521, "ttl": 5,
             "data": {"stations": [{"station_id": "10001", "num_bikes_available": 4,
                                    "num_docks_available": 12, "is_renting": true, "...": "..."}]}}}
```

The poll time is the `_id`, so storing the same poll twice keeps one document. Two readers:

* `bikeability_pipeline.bronze.export_velov_polls_mongo` exports the polls to PostgreSQL
  (`bronze.velov_status_readings`, the nested array flattened to one row per station and poll),
  incrementally: only the polls newer than the latest one in bronze. dbt cleans them in
  `silver.stg_velov_readings` (local hour, closed / empty / full station), used by BQ11.
* `velov.station_days` computes the departures per station and day from the same polls
  (consecutive polls of a day); the dbt test `assert_velov_days_have_readings` checks that every
  station day is backed by the exported readings.

Without `MONGO_URI` (command line outside Docker, tests on sample data) the polls are read from
and written to JSONL files in `Data/Velov/status/`. Polls collected as JSONL before MongoDB
was added are imported once with
`docker compose exec airflow-scheduler python -m bikeability.velov.pipeline --step import_jsonl_to_mongo`.
Browse the collection: `docker compose exec mongo mongosh -u <MONGO_USER> -p <MONGO_PASSWORD>
--authenticationDatabase admin velov --eval 'db.station_status.countDocuments()'`.

## Warehouse: bronze (Python), silver and gold (dbt)

Database `bikeability` in the `warehouse` service of the stack (PostgreSQL 16, host port
`WAREHOUSE_PORT` = 5440). PostGIS is not used: geometries are WKT text (EPSG:4326). Medallion
layers, one schema each:

| Schema | Built by | Content |
|---|---|---|
| `bronze` | Airflow, Python (`src/bikeability/warehouse/bronze.py`) | `osm_segments` (one row per OSM way and extract), `baac_crashes` (one row per crash, with the OSM way of its street), `velov_status_readings` (exported from MongoDB, one row per station and poll), `velov_station_days`, `velov_station_segments`, `grandlyon_segment_lanes`. Each load replaces the slice it owns: an OSM extract, a BAAC year, the Vélo'v days, so a re-run never duplicates rows. |
| `silver` | dbt views (`dbt/models/silver/`) and seeds | `stg_osm_segments` (latest extract), `stg_crashes` (crashes on the cycling network), `stg_velov_readings` (polls in local time, station state), `stg_velov_segment_days` (stations within 300 m summed per way and day), `stg_grandlyon_lanes`; seeds `infrastructure_types` and `french_public_holidays`. |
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
`bikeability_dwh`. Documentation site of the dbt project (models, columns, tests, lineage):

```bash
docker compose exec -e DWH_HOST=warehouse -e DWH_PORT=5432 -e DWH_USER=<WAREHOUSE_USER> \
  -e DWH_PASSWORD=<WAREHOUSE_PASSWORD> airflow-scheduler bash -c \
  'cd /opt/airflow/dbt && $DBT_BIN docs generate --profiles-dir .'
python -m http.server 8081 --directory dbt/target     # then open http://localhost:8081
```

Layers of the dbt project (bronze tables are dbt sources):

```mermaid
flowchart LR
  subgraph bronze
    bo[osm_segments]
    bc[baac_crashes]
    br[velov_status_readings]
    bd[velov_station_days]
    bp[velov_station_segments]
    bg[grandlyon_segment_lanes]
  end
  subgraph silver
    so[stg_osm_segments]
    sc[stg_crashes]
    sr[stg_velov_readings]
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
    si2[segment_index]
  end
  bo --> so --> snap[(snap_segments)] --> ds
  bc --> sc
  bd & bp --> sv
  br --> sr
  bg --> sg
  sh & sc --> dd
  si --> di
  sc & dd & ds & di --> fb
  sv & dd & ds --> fv
  ds & di & fb & fv & sg --> si2
```

**dbt lineage graph** (from `dbt docs`), data models only: bronze sources in green, then seeds,
silver views, the segment snapshot, the gold dimensions and facts and `segment_index`.

![dbt lineage graph, models](screenshots/dbt_lineage_models.png)

The whole dbt DAG, with the singular tests (`assert_*`, `warn_*`) and the analyses (`bq*`, the
Project 1 queries) downstream of the models they read:

![dbt lineage graph, models, tests and analyses](screenshots/dbt_lineage_full.png)

Changes from the Project 1 model: `dim_period` is replaced by `dim_date` (grain: the day),
`dim_area` is dropped, the Vélo'v measures move to their own fact table, which has no
infrastructure dimension, and the index is computed in its own model (`segment_index`) instead of columns of the fact table.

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

**dbt tests** (run by `dbt build`): `unique` / `not_null` on
every key, `relationships` from the facts to the dimensions and from silver to the seeds,
`accepted_values` on the infrastructure codes and the day of week, and singular tests in
`dbt/tests/`: fact grains, every silver crash counted once in gold, 0 ≤ severe ≤ crashes, one
current version per OSM way, every part of the index between 0 and 1 and the index between 0
and 100.

**Grand Lyon lanes on the streets** (task `grandlyon.match_lanes`, file
`Data/staging/grandlyon/segment_lanes.parquet`). A built lane is attached to an OSM street when it
covers at least half of the street within 10 m and runs in the same direction (within 20°); with
several lanes the most protective type wins. The file gives, per street, the Grand Lyon code, the
OSM code and whether they agree. It is loaded into `bronze.grandlyon_segment_lanes` and cleaned in
`silver.stg_grandlyon_lanes`, and used by the index.

## Bikeability index

`gold.segment_index` (dbt model `dbt/models/gold/segment_index.sql`): one row per current street
segment, computed from the facts and the dimensions. The index is not a column of the fact
tables: their grain is the day, while the index scores a segment over the whole time window of
both facts (crashes 2021–2025, every Vélo'v day loaded).

Five parts, each scored 0–1, from the data loaded today; index = 100 × weighted mean.

| Part | Weight | Data | Score |
|---|---|---|---|
| Infrastructure | 0.35 | `dim_segment.osm_infra_code`, Grand Lyon lanes, `dim_infrastructure.protection_score` | protection score (separated track 1, shared path 0.85, painted lane 0.55, bus lane 0.50, contraflow 0.45, calm street 0.40, mixed traffic 0); where a Grand Lyon lane covers the street, blended with it by its coverage. The Grand Lyon type is the segment's `infra_code` when it covers at least half of the street. |
| Safety | 0.25 | `fact_segment_bikeability` (every version of the street) | exp(−density / 10), density = (crashes + 2 × severe crashes) per km over 2021–2025, segments shorter than 100 m counted as 100 m |
| Traffic exposure | 0.20 | `dim_segment.maxspeed`, `highway_class` | 1 on car-free ways (cycleway, path, footway, pedestrian, bridleway, track) and separated facilities; else from the speed limit: ≤ 20 km/h 1, ≤ 30 0.75, ≤ 50 0.35, ≤ 70 0.1, faster 0. 65 % of the segments have no `maxspeed` tag: they take the median tagged limit of their road type. |
| Services | 0.10 | `fact_segment_velov` | Vélo'v stations within 300 m, 3 or more = 1 |
| Surface | 0.10 | `dim_segment.surface` | smooth paved 1, cobbles / compacted / fine gravel 0.5, other unpaved 0.2; untagged roads 1 (paved), untagged paths 0.5 |

The weights (`index_weights`) and the safety reference density (`safety_reference_density`) are
dbt variables in `dbt/dbt_project.yml`: a sensitivity analysis only changes them, e.g.
`dbt build --select segment_index --vars '{index_weights: {infra: 0.5, safety: 0.2, traffic: 0.2, services: 0.05, surface: 0.05}}'`.
Lighting (`lit`) is left out: only 31 % of the segments are tagged. Car traffic, slope, bike
parking and pumps (Project 1 parts) join the index when their data is loaded.

Reading the scale: crashes are rare on a given segment and most streets are paved, so safety and
surface give about 35 points to almost every segment; a 50 km/h street without any facility
scores 42–52 (depending on the Vélo'v stations nearby), a separated track without crashes 90–100.
Median of the network: 60.

## Results of the Project 1 queries

The business questions of Project 1, adapted to the warehouse: `dim_area` is not part of the
model, so "per area" becomes per road type (`highway_class`) or per named street, and the
Project 1 view `v_latest` is replaced by `segment_index`. The queries are dbt analyses
(`dbt/analyses/`, compiled with `ref()` against the real schemas). Regenerate the tables below:

```bash
docker compose exec airflow-scheduler python -m bikeability.warehouse.analyses
```

Results of 2026-11-30 (OSM extract of 2026-11-30, BAAC 2021–2025, Vélo'v polls of 2026-11-30:
the departures of BQ4 come from a few polls scaled to a day and will change once `velov_poll`
has run for longer).

**BQ1 / KPI 1 - How bikeable is each type of road, and how do they rank?**  
`dbt/analyses/bq01_index_by_road_type.sql`

| highway_class | weighted_index | km | rank |
|---|---|---|---|
| cycleway | 91.2 | 330.1 | 1 |
| pedestrian | 88.2 | 59.9 | 2 |
| footway | 84.3 | 84.1 | 3 |
| path | 80.1 | 885.4 | 4 |
| living_street | 71.1 | 173.1 | 5 |
| primary | 66 | 304.8 | 6 |
| tertiary | 63.3 | 506 | 7 |
| residential | 59.7 | 1902.8 | 8 |
| secondary | 58.8 | 378.8 | 9 |
| unclassified | 57.3 | 877 | 10 |
| service | 52.5 | 1218 | 11 |
| track | 49.5 | 682.8 | 12 |
| trunk_link | 43 | 86.8 | 13 |
| trunk | 38.6 | 130.3 | 14 |

**BQ2 / KPI 2 - What share of the streets open to cars is separated from them, or has no facility?**  
`dbt/analyses/bq02_separated_share.sql`

| highway_class | km | pct_separated | pct_no_facility |
|---|---|---|---|
| living_street | 173.1 | 1.3 | 0 |
| primary | 304.8 | 34.5 | 30.9 |
| residential | 1902.8 | 2.1 | 48.2 |
| secondary | 378.8 | 14.3 | 38.2 |
| tertiary | 506 | 14.8 | 33.5 |
| trunk | 130.3 | 0.5 | 99.5 |
| unclassified | 877 | 6 | 55.3 |
| all these road types | 4272.9 | 7.7 | 45.4 |

**BQ3 / KPI 3 - Are cyclists safer on separated tracks than on painted lanes?**  
`dbt/analyses/bq03_crashes_by_infrastructure.sql`

| infrastructure | km | crashes | severe_crashes | crashes_per_100_km | severe_per_100_km |
|---|---|---|---|---|---|
| Cycle track physically separated from motor traffic | 571.9 | 247 | 41 | 43.2 | 7.2 |
| Greenway, path or pedestrian area shared with pedestrians, no motor traffic | 1129.8 | 25 | 6 | 2.2 | 0.5 |
| Painted cycle lane on the carriageway | 520.6 | 312 | 40 | 59.9 | 7.7 |
| Bus lane open to bicycles | 84.9 | 144 | 32 | 169.6 | 37.7 |
| One-way street where bicycles ride both ways | 260.1 | 71 | 11 | 27.3 | 4.2 |
| Mixed traffic limited to 30 km/h or less (zone 30, zone de rencontre) | 1243.7 | 145 | 27 | 11.7 | 2.2 |
| Mixed traffic above 30 km/h, no cycling facility | 3155.9 | 109 | 20 | 3.5 | 0.6 |
| Infrastructure could not be determined | 679.5 | 0 | 0 | 0 | 0 |

**BQ4 - (Planners) Where should the Métropole invest first?**  
`dbt/analyses/bq04_invest_first.sql`

| street_name | highway_class | infra_code | length_m | street_index | velov_departures_per_day | priority_score |
|---|---|---|---|---|---|---|
| Quai Jules Courmont | primary | MIXED_TRAFFIC | 293 | 52 | 1101 | 528.5 |
| Rue Gasparin | residential | BUS_LANE | 229 | 68.7 | 1659.6 | 520.1 |
| Rue de la Barre | primary | LANE | 215 | 62.4 | 1051.7 | 395.4 |
| Rue Auguste Comte | residential | CONTRAFLOW | 636 | 72.1 | 1281.6 | 357.4 |
| Rue de Marseille | tertiary | CALM_STREET | 467 | 69.2 | 1150.3 | 354.5 |
| Quai Jules Courmont | primary | BUS_LANE | 1379 | 67.1 | 1002.4 | 329.3 |
| Rue Président Édouard Herriot | residential | BUS_LANE | 1031 | 74.6 | 1228.4 | 311.5 |
| Rue Ferrandière | residential | CONTRAFLOW | 244 | 75.8 | 1243.4 | 301.5 |
| Trémie n° 4 | trunk | MIXED_TRAFFIC | 250 | 47 | 558.7 | 296.1 |
| Trémie n°2 | trunk_link | MIXED_TRAFFIC | 249 | 47 | 558.7 | 296.1 |

**BQ5 - Which busy, fast roads have no separation between bikes and cars? (data not loaded yet: Criter car counts)**

**BQ6 - Where are the steep climbs with no Vélo'v nearby? (data not loaded yet: slopes)**

**BQ7 - (Cyclists) What are the most and the least bikeable named streets?**  
`dbt/analyses/bq07_best_and_worst_streets.sql`

| list | street_name | street_index | length_m | crashes |
|---|---|---|---|---|
| most bikeable | VL7 | 100 | 2292 | 0 |
| most bikeable | VL1 | 100 | 1604 | 0 |
| most bikeable | Pont Lafayette | 100 | 702 | 0 |
| most bikeable | VL4 | 100 | 681 | 0 |
| most bikeable | Rue de la Physique | 100 | 541 | 0 |
| most bikeable | Rue Raoul Servant | 99.6 | 988 | 0 |
| most bikeable | Tunnel de Vivier-Merle | 99.5 | 742 | 0 |
| most bikeable | Rue Paul Montrochet | 98.9 | 923 | 0 |
| most bikeable | Promenade Jeanne-Barret | 98.7 | 606 | 0 |
| most bikeable | Rue du Général Mouton-Duvernet | 97.6 | 1852 | 2 |
| least bikeable | Rocade Est | 34.9 | 26 941.0 | 1 |
| least bikeable | Chemin de Porte | 35 | 2207 | 0 |
| least bikeable | Chemin de Guillon | 35 | 1323 | 0 |
| least bikeable | Route de Beaucaire | 35 | 783 | 0 |
| least bikeable | Route de la Chapelle | 35 | 603 | 0 |
| least bikeable | Chemin de Rechin | 35 | 601 | 0 |
| least bikeable | Route de Valencin | 35.3 | 1524 | 0 |
| least bikeable | Boulevard Urbain Sud | 36.1 | 14 125.0 | 0 |
| least bikeable | Chemin Saint-Martin | 37 | 1740 | 0 |
| least bikeable | Viaduc de la Feyssine | 37 | 999 | 0 |

**BQ8 - (Data quality) How much can we trust the index?**  
`dbt/analyses/bq08_trust.sql`

| scope | km_with_grandlyon_lane | pct_sources_agree |
|---|---|---|
| cycleway | 213.3 | 79.5 |
| living_street | 41.3 | 73 |
| path | 116.8 | 81.4 |
| pedestrian | 21.2 | 39.7 |
| primary | 148.9 | 65.8 |
| residential | 318.3 | 68.7 |
| secondary | 140.7 | 64.3 |
| service | 34.8 | 29.2 |
| tertiary | 180.1 | 60.9 |
| unclassified | 148.8 | 56.1 |
| all streets with a Grand Lyon lane | 1390.3 | 66.8 |

**BQ8 (continued) - Crash match rate: BAAC crashes attached to a street vs off the network.**  
`dbt/analyses/bq08b_crash_match_rate.sql`

| crash_year | crashes_in_baac | attached_to_a_street | off_network | match_rate_pct |
|---|---|---|---|---|
| 2021 | 273 | 272 | 1 | 99.6 |
| 2022 | 231 | 230 | 1 | 99.6 |
| 2023 | 193 | 192 | 1 | 99.5 |
| 2024 | 176 | 176 | 0 | 100 |
| 2025 | 183 | 183 | 0 | 100 |
| all years | 1056 | 1053 | 3 | 99.7 |

**BQ9 - (SCD 2) Which segments changed since the previous OSM extract, and how?**  
`dbt/analyses/bq09_changed_segments.sql`

_No rows._

**BQ10 (new, uses dim_date) - How do cyclist crashes evolve per year, and how severe are they?**  
`dbt/analyses/bq10_crashes_over_time.sql`

| year | crashes | severe_crashes | pct_severe |
|---|---|---|---|
| 2021 | 272 | 38 | 14 |
| 2022 | 230 | 32 | 13.9 |
| 2023 | 192 | 38 | 19.8 |
| 2024 | 176 | 34 | 19.3 |
| 2025 | 183 | 35 | 19.1 |

**BQ10 (continued) - Are crashes more frequent on working days, weekends or public holidays?**  
`dbt/analyses/bq10b_crashes_by_day_type.sql`

| day_type | days | crashes | crashes_per_day |
|---|---|---|---|
| working day | 1261 | 865 | 0.686 |
| weekend | 510 | 170 | 0.333 |
| public holiday | 55 | 18 | 0.327 |

**BQ11 (new, from the MongoDB polls) - When are Vélo'v stations empty or full during the day?**  
`dbt/analyses/bq11_velov_availability_by_hour.sql`

| hour | polls | readings | pct_stations_empty | pct_stations_full | avg_bikes_per_station |
|---|---|---|---|---|---|
| 16 | 5 | 2295 | 12.7 | 1.9 | 6.7 |
| 18 | 2 | 918 | 14.5 | 2.6 | 5.3 |
| 19 | 4 | 1836 | 13.2 | 3.4 | 5.9 |

Notes on the results:

- BQ3 counts crashes per km of street, not per kilometre ridden: separated tracks and bus lanes
  are on the busiest axes, so they collect more crashes per km. Bike traffic counts would be
  needed to compare risk per trip (data not loaded yet).
- BQ7: `VL1`, `VL4`, `VL7` are Voies Lyonnaises (the Métropole's cycle highways), named that way in
  OpenStreetMap.
- BQ11 only covers the hours polled so far; it fills up as `velov_poll` runs.
- BQ9 has no rows because only one OSM extract has been loaded; the SCD 2 history was checked on
  a test database with a second extract (renamed street, removed way).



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
