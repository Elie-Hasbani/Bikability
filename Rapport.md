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

  subgraph pg["PostgreSQL warehouse"]
    bronze[(bronze<br/>raw tables)]
    silver[(silver<br/>dbt views + seeds)]
    snap[(snapshots<br/>SCD 2 segments)]
    gold[(gold<br/>star schema + segment_index)]
  end

  gbfs --> poll --> mongo
  baac & osm & gl --> pipe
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
* **OpenStreetMap**: the Geofabrik Rhône-Alpes extract in `Data/Map/` ingested by the DAG.
* **Grand Lyon** (data.grandlyon.com WFS, downloaded by the DAG): `metropole-de-lyon:pvo_patrimoine_voirie.pvoamenagementcyclable`
  (cycle lanes, layer names in `config.GRANDLYON_LAYERS`).
* **Vélo'v** (GBFS, downloaded by `velov_poll` / `velov_stations`): history only starts with the first poll.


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