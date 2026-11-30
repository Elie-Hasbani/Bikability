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

Still placeholders (`EmptyOperator`): bike parking, pumps, Criter counters and slopes. The index uses only the data loaded so
far (see **Bikeability index**).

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

## Quick start (Docker): everything to launch

**Disclaimer** The first run will take longer than the rest because the Open Street Map file is downloaded and parsed, wich in turn is cached for quicker processing in the later runs.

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
   
7. Results: star schema in the warehouse, database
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

![alt text](image.png)

The last task, `dbt_build`, refreshes silver and gold and runs every dbt test: a failing test
fails the run.

The Vélo'v statuses come from a second DAG, `velov_poll` (every 15 minutes, one MongoDB document
per poll, see **Vélo'v polls in MongoDB**), and the station list from `velov_stations` (daily).
`station_days` turns the polls of every complete day into one row per station and day.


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
| `bronze` | Airflow, Python (`src/bikeability/warehouse/bronze.py`) | `osm_segments` (one row per OSM way and extract), `baac_crashes` (one row per crash, with the OSM way of its street), `velov_status_readings` (exported from MongoDB, one row per station and poll), `velov_station_days`, `velov_station_segments`, `grandlyon_segment_lanes`. Each load replaces the slice it owns: an OSM extract, a BAAC year, the Vélo'v days, so a re-run never duplicates rows. |
| `silver` | dbt views (`dbt/models/silver/`) and seeds | `stg_osm_segments` (latest extract), `stg_crashes` (crashes on the cycling network), `stg_velov_readings` (polls in local time, station state), `stg_velov_segment_days` (stations within 300 m summed per way and day), `stg_grandlyon_lanes`; seeds `infrastructure_types` and `french_public_holidays`. |
| `snapshots` | dbt snapshot (`dbt/snapshots/snap_segments.yml`) | history of every OSM way (SCD 2, check strategy on the tracked attributes). |
| `gold` | dbt tables (`dbt/models/gold/`) | the star schema below. |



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

