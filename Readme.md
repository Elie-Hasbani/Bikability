# Bikeability index of Lyon — data pipelines

IF5OT7 Data Engineering, Project 2 (INSA Lyon). One Airflow DAG builds the data of the
bikeability index of the Métropole de Lyon.

Implemented so far:

| Part | What it does |
|---|---|
| OSM street reference | Reads the regional `.osm.pbf` (the street-name reference, never modified) and caches the Métropole de Lyon boundary and every bike-relevant street. |
| BAAC road crashes | BAAC csv files → cyclist crashes of the Grand Lyon, attached to an OSM street, with the infrastructure where the crash happened (`infra_code`), quality-checked, exported as a JSON document grouped by OSM road name. |
| Gold star schema (PostgreSQL) | Creates the star schema and loads `dim_date`, `dim_infrastructure`, `dim_segment` (SCD 2) and the crash measures of `fact_segment_bikeability`. |

Every other task of the DAG (other sources, Vélo'v facts, Postgres bronze loads, dbt models and
tests) is a placeholder (`EmptyOperator`) until it is implemented.

## Repository layout

```
dags/bikeability_pipeline.py      Airflow DAG (real tasks + mocks)
src/bikeability/
  config.py                       paths and parameters (environment variables / DAG params)
  osm_reference.py                boundary + streets read from the .osm.pbf (shared by all sources)
  street_names.py                 normalisation and fuzzy comparison of French street names
  infrastructure.py               infra_code vocabulary + OSM tag rule
  io_utils.py                     atomic file writes
  baac/                           BAAC pipeline, one module per step (pipeline.py runs them)
  warehouse/                      gold star schema: DDL (schema.py), one loader per table (load.py runs them)
Data/
  BAAC/                           raw BAAC csv files (caract-2025.csv, lieux-2025.csv, vehicules-2025.csv, usagers-2025.csv)
  Map/                            OpenStreetMap extract (rhone-alpes-YYMMDD.osm.pbf)
  staging/                        intermediate files (generated, safe to delete)
  output/baac/                    final JSON, data-quality report (generated)
Dockerfile, docker-compose.yml    Airflow 3.1 + PostgreSQL 16
requirements.txt                  Python libraries (pinned to the Airflow 3.1.0 constraints)
```

## Input data

* **BAAC** (ONISR, data.gouv.fr, "Bases de données annuelles des accidents corporels de la
  circulation routière"): the 4 csv files of a year in `Data/BAAC/`. Vintages 2019 and later
  are supported (official file names of every year are recognised).
* **OpenStreetMap**: the Geofabrik Rhône-Alpes extract in `Data/Map/`
  (<https://download.geofabrik.de/europe/france/rhone-alpes-latest.osm.pbf>, ≈ 530 MB, not in git).
  The most recent `*.osm.pbf` of the folder is used unless `OSM_PBF_FILE` names another one.

## Run the BAAC pipeline without Airflow

Python 3.12, from the repository root:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

PYTHONPATH=src python -m bikeability.baac.pipeline --year 2025            # every step (≈ 2.5 min the first time)
PYTHONPATH=src python -m bikeability.baac.pipeline --step match_osm_streets   # one step
PYTHONPATH=src python -m bikeability.baac.pipeline --list                 # step names
```

The first run reads the `.osm.pbf` (≈ 100 s); later runs reuse the cache in
`Data/staging/osm/` and take a few seconds.

## Run with Airflow (Docker)

Prerequisite on Windows/WSL: Docker Desktop running, with *Settings ▸ Resources ▸ WSL
integration* enabled for your distribution (`docker compose version` must work in WSL).
Stop the course Airflow stack first if it uses ports 8080/5432 (or change them in `.env`).

```bash
cp .env.example .env               # set AIRFLOW_UID=$(id -u) and a JWT secret (see the file)
mkdir -p logs config plugins
docker compose build               # Airflow 3.1 image + requirements.txt
docker compose up airflow-init     # once: database, admin user (exit code 0 expected)
docker compose up -d
```

1. Open <http://localhost:8080> (login from `.env`, `airflow` / `airflow` by default).
2. Un-pause `bikeability_pipeline`, then *Trigger* it. The form shows the parameters below
   (`year` = BAAC vintage to process).
3. Results appear in `Data/output/baac/` on the host; task logs in the UI (or `logs/`).

Stop with `docker compose down` (`down -v` also deletes the Postgres volume).

The `warehouse` tasks write to the PostgreSQL of the course OLAP stack (`db_olap`, port 5434),
reached from the Airflow containers through `host.docker.internal`: start that stack first.

### Parameters

| Environment variable | DAG param | Default | Meaning |
|---|---|---|---|
| `BIKEABILITY_DATA_DIR` | – | `<repo>/Data` (`/opt/airflow/data` in Docker) | data folder |
| `BAAC_YEAR` | `year` | 2025 | BAAC vintage (file version) |
| `OSM_PBF_FILE` | `osm_pbf_file` | newest `*.osm.pbf` | OSM extract in `Data/Map` |
| – | `intersection_radius_m` | 15 | circle drawn around crashes at an intersection |
| – | `max_snap_distance_m` | 50 | beyond it, a crash stays unmatched |
| – | `name_search_radius_m` | 500 | unnamed OSM segment: radius searched for the OSM street named like the address |
| – | `name_match_threshold` | 80 | minimum street-name similarity (0–100) |
| – | `min_match_rate` | 0.9 | quality gate on the share of matched crashes |
| – | `use_osm_infra_fallback` | true | OSM tags give the `infra_code` when BAAC cannot |
| – | `force_osm_rebuild` | false | rebuild the OSM cache |

The same parameters exist as command-line flags (`python -m bikeability.baac.pipeline --help`).

Warehouse connection (environment / `.env`, see `.env.example`): `DWH_HOST` (localhost;
`DWH_DOCKER_HOST` = host.docker.internal inside Airflow), `DWH_PORT` (5434), `DWH_DB`
(bikeability, created on first load), `DWH_SCHEMA` (gold), `DWH_USER`, `DWH_PASSWORD`.
`DATE_DIM_START_YEAR` (2019) sets the first day of `dim_date`.

## The Airflow DAG

`bikeability_pipeline`, monthly, `catchup=False`, one active run at a time. Solid boxes are
implemented, dashed boxes are mocks.

```mermaid
flowchart LR
  start --> dl_osm[download_osm_pbf]:::mock --> osm[build_osm_reference]
  start --> dl_baac[download_baac_csv]:::mock --> b1
  subgraph baac
    b1[ingest_csv] --> b2[filter_grand_lyon] --> b3[filter_bikes] --> b4[merge_tables]
    b4 --> b5[match_osm_streets] --> b6[assign_infra_code] --> b7[quality_checks] --> b8[export_json]
  end
  osm --> b2
  start --> gl[ingest_grandlyon_wfs]:::mock --> lgl[load_grandlyon]:::mock
  start --> vv[export_velov_from_mongo]:::mock --> lvv[load_velov]:::mock --> cvv[check_velov_capacity]:::mock
  start --> cr[ingest_criter]:::mock --> lcr[load_criter]:::mock
  start --> te[ingest_terrain]:::mock --> lte[load_terrain]:::mock
  subgraph warehouse
    w0[create_schema] --> wd[load_dim_date] & wi[load_dim_infrastructure] & ws[load_dim_segment]
    wd & wi & ws --> wf[load_fact_crashes]
    wd & ws --> wv[load_fact_velov]:::mock
  end
  start --> w0
  osm --> ws
  b8 --> wf
  cvv --> wv
  wf & wv & lgl & lcr & lte --> s[dbt_run_silver]:::mock --> g[dbt_run_gold]:::mock --> t[dbt_test]:::mock
  classDef mock stroke-dasharray: 5 5
```

Steps pass data through Parquet files in `Data/staging/baac/<year>/`. Every file is written
to a temporary name and then renamed, and a run of a given year overwrites the files of that
year: re-running the DAG never duplicates rows (identical output, checked).

## BAAC pipeline

| Step | Output |
|---|---|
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

## Gold star schema (PostgreSQL)

Database `bikeability`, schema `gold`, in the PostgreSQL 18 container of the course OLAP stack
(`db_olap`, host port 5434). PostGIS is not installed there: geometries are WKT text (EPSG:4326).
DDL: `src/bikeability/warehouse/schema.py`.

```bash
PYTHONPATH=src python -m bikeability.warehouse.load --year 2025            # schema + every table (≈ 10 s)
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
| `dim_infrastructure` | the 7 `infra_code` + `N/A` (key 0): labels, `is_separated`, `protection_score` (proposal), OSM rule; `grandlyon_values` left for the Grand Lyon ingestion | upsert, fixed keys |
| `dim_segment` | every street segment (OSM way) extracted for the Métropole de Lyon: name, highway class, ref, surface, maxspeed (km/h), lit, oneway, cycleway tags, bicycle access, `osm_infra_code` (OSM tag rule), length, WKT geometry | SCD 2 (below) |
| `fact_segment_bikeability` | grain segment × day × infrastructure. Crash measures from the BAAC JSON; the other measures and index components stay empty until their sources are loaded | reset the year's crash measures, upsert, delete empty rows |
| `fact_segment_velov` | grain segment × day: Vélo'v station count, average bikes and docks, daily departures | not loaded yet (Vélo'v ingestion) |

**`dim_segment` (SCD 2).** Snapshot date = date of the OSM extract (`rhone-alpes-261102` →
2026-11-02). Tracked attributes (name, class, ref, surface, maxspeed, lit, oneway, cycleway,
bicycle, `osm_infra_code`) are hashed: when the hash changes in a newer extract, the current
version is closed (`valid_to` = snapshot − 1 day) and a new one starts at the snapshot. Ways that
disappear are closed the same way. Geometry and length are overwritten (type 1). The first load
starts at 1900-01-01 so that older facts find their segment; re-loading the same extract changes
nothing and an older extract is refused (all checked on a test schema).

**Crash facts.** The JSON gives `num_acc`, road, segment (`osm_way_id`), `infra_code` and date;
the severity is looked up by `num_acc` in the staging file of the same run (the load stops if
road, segment, date or `infra_code` disagree). The segment version is the one valid on the crash date.
`crash_severe_count` counts crashes with a cyclist killed or hospitalised; `crash_rate_per_km`
= crashes / segment length, not additive (recompute it from sums when aggregating).

## Output: `Data/output/baac/bike_crashes_grand_lyon_<year>.json`

Cyclist crashes grouped by road (`road_name`, the OSM street name). Each road starts with the
list of its OSM ways, then one document per crash:

```json
{
  "Accidents": {
    "Avenue du Point du Jour": [
      {"osm_way_id": [1823140, 242393319, 242393725, 673978063, 803758650, 1572184565, 1572184566]},
      {"num_acc": "202500024511", "osm_way_id": 1823140, "infra_code": "LANE", "date": "2025-06-26"},
      {"num_acc": "202500024732", "osm_way_id": 803758650, "infra_code": "LANE", "date": "2025-11-18"}
    ],
    "Avenue Jean Jaurès": [ ... ]
  }
}
```

| Field | Meaning |
|---|---|
| key under `Accidents` | OSM street name of the crashes (`road_name`, see Street matching) |
| first document: `osm_way_id` (list) | every OSM way (= `dim_segment` segment) of the road: the ways of the street layer carrying that name, plus the unnamed ways (cycle track, slip road) its crashes are attached to. A name used in several communes is one road, so the list covers all of them |
| `num_acc` | BAAC crash identifier (string) |
| `osm_way_id` (number) | OSM way the crash is attached to, always one of the road's ways; `null` if unmatched |
| `infra_code` | infrastructure on which the crash happened (`crash_infra_code`) |
| `date` | crash date, `YYYY-MM-DD` |

Roads are sorted alphabetically (case and accents ignored), crashes by date. Every other column
(crash, place, bike, cyclist, OSM match, rules applied) stays in the staging file
`Data/staging/baac/<year>/06_cyclists_infra.parquet` (one row per cyclist, key
`(num_acc, id_vehicule, id_usager)`); BAAC codes keep their official values there.

## Results for 2025

| | |
|---|---|
| Crashes in France → inside the Métropole | 55 093 → 1 360 |
| Crashes involving a bike | 183 (193 bikes: 157 bicycles, 36 e-bikes) |
| Cyclists | 196: 1 killed, 35 hospitalised, 133 slightly injured, 27 unharmed |
| Crashes matched to an OSM street | 183 / 183, median distance 2.2 m |
| Street name agreement BAAC / OSM | 97 % of the matched crashes |
| Road name taken from the `.osm.pbf` | 183 / 183 (174 from the matched segment, 9 from the street named like the address); no BAAC fallback needed |
| Output JSON | 141 roads (2 865 OSM ways), 183 crashes (most: Cours Émile Zola 9, Cours Gambetta 5, Avenue Jean Jaurès 5) |
| `infra_code` (crashes) | LANE 75, CALM_STREET 29, TRACK 28, MIXED_TRAFFIC 22, BUS_LANE 21, CONTRAFLOW 6, SHARED_PATH 2 (all from BAAC fields) |
| Gold schema | `dim_date` 2 922 days, `dim_infrastructure` 8 rows, `dim_segment` 57 043 segments (31 427 named), `fact_segment_bikeability` 183 rows = 183 crashes (35 severe) on 176 segments |
