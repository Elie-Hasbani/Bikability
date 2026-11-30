# Changelog

Append-only: new entries go at the bottom, earlier entries are never edited.

## 2026-10-18 · Rendu 1
- Design report (2 pages, LaTeX), star schema DDL, synthetic sample, demo queries BQ1–BQ9, data dictionary.
- Fact grain: one OSM street segment × one analysis period. Dimensions: segment (SCD 2), area (SCD 1),
  infrastructure (static), period (static).
- Files now in `rendu1/`.

## 2026-11-16 · Pipeline for Persons B, C and D
- Decisions: Vélo'v polls land as daily JSON Lines files (no MongoDB); each side of a street has its own
  facility (`infra_left_key`, `infra_right_key`, role-playing `dim_infrastructure`); Zone 30 becomes
  `dim_segment.is_calm_zone` and leaves the facility list; segments are keyed by (`osm_way_id`, `part_no`)
  so long ways can be cut; `bike_daily_flow` added (Criter also counts bikes); new facility CYCLE_STREET
  (vélorue).
- Docker Compose stack: Airflow 3.1 (LocalExecutor), PostGIS warehouse, Jupyter, map server.
- DAGs: `poll_velov_status`, `ingest_velov_stations`, `ingest_grandlyon_lanes`, `ingest_grandlyon_services`,
  `ingest_areas`, `ingest_elevation`, `landing_to_staging`, `staging_to_production`.
- Person B: Grand Lyon lanes (validity filter, vocabulary mapping, side detection, lane ↔ street matching,
  `sources_agree`), Vélo'v station status and statistics (averages, estimated departures, % time empty/full).
- Persons C/D: parking, pumps, Criter counters, slope from IGN altimetry, areas, dimensions, fact, index,
  serving views, queries BQ1–BQ11, notebook, map (`web/`).
- Data-quality checks recorded in `dq.check_result`; rejects in `dq.crash_reject`, `dq.lane_reject`.
- Offline sample (`data/sample`, invented) and stand-in for Person A's tables; 60 tests pass.
- `docs/ROADMAP_PERSON_A.md`: what Person A delivers (`stg.osm_way`, `stg.crash_cyclist`) and how.

## 2026-11-30 · Mockup and real-data preview
- `docs/mockup/product_view_mockup.png` (+ `.svg`): annotated mockup of the product view (map, weight
  knobs, colour-by, ranking, segment detail).
- `web/preview/`: area-level version of the product on real public data (66 communes and arrondissements,
  bike crashes 2019–2023, Grand Lyon cycle lanes, Vélo'v stations, Voies Lyonnaises). Car traffic and slope
  knobs disabled until the pipeline runs on real streets. Sources in `web/preview/SOURCES.md`.
- README rewritten for the pipeline; `docs/data_dictionary.md` rewritten for the new schema.

## 2026-11-30 · Merged into Elie's repository (Bikability)
- The 2026-11-16 pipeline is replaced by a port onto Elie's code: his Airflow DAG, Postgres warehouse (no
  PostGIS), `Settings`, `io_utils`, `osm_reference` and star schema are kept; the old stack stays in a git stash.
- One infrastructure code per segment with his 7 codes (no left/right keys, no `is_calm_zone`, no
  CYCLE_STREET: vélorue → CALM_STREET). Spatial joins in Python (geopandas). dbt and bronze placeholders
  replaced by Python steps in `warehouse/`.
- Added: `grandlyon/` (WFS download, lane mapping and matching, parking / pumps / Criter), `velov/` (GBFS
  polls as daily JSONL, station days, stations within 300 m, DAGs `velov_poll` and `velov_stations`),
  `terrain.py` (IGN altimetry), `warehouse/fact_velov.py`, `warehouse/fact_index.py` (index rows on the build
  day), `warehouse/export_map.py`, `sql/queries.sql` (BQ1–BQ9), notebook, map (`web/`), Jupyter and web
  services in `docker-compose.yml`.
- Schema change: `dim_segment.insee_code` and `area_name` (commune or arrondissement, from the OSM admin
  boundaries of the same extract). `dim_infrastructure.grandlyon_values` is now filled.
- Tests: `tests/` (8 tests on synthetic data in `tests/data/`, including the warehouse end to end).
- `web/preview/` now uses the same lane mapping and protection scores as the pipeline.

## 2026-11-30 · Persons C and D's parts taken out
- Removed until Persons C and D do them: parking, pumps and Criter (`grandlyon/services.py`), slopes
  (`terrain.py`), the index (`warehouse/fact_index.py`), the map (`export_map.py`, `web/`, `scripts/`), the
  queries and notebook (`sql/`, `notebooks/`), the `jupyter` and `web` services, and the commune /
  arrondissement columns of `dim_segment` (`osm_reference.py`, `schema.py`, `dim_segment.py` back to Elie's).
- In the DAG they are placeholders: `ingest_grandlyon_services`, `ingest_criter`, `ingest_terrain`,
  `load_services`, `load_terrain`, `load_fact_index`, `export_map` (74 tasks).
- What stays (Person B): Grand Lyon cycle lanes (download, mapping, matching, checks), Vélo'v (polls, station
  days, matching, checks, `fact_segment_velov`), `dim_infrastructure.grandlyon_values`, 6 tests.
- `tests/README.md`: how to get the data and run the tests.

## 2026-11-30 · First real-data test run
- Run by Claude Code with `tests/README.md`: tests, DAG import, real OSM / Grand Lyon / Vélo'v data, warehouse and
  Airflow run all passed (74/74 tasks). 1 053 of 1 056 crashes loaded, 0.938 of the built lanes matched to a street.
- Vélo'v: `last_reported` of the feed does not move when the bike count changes, so the 60 min stale rule dropped
  94 % of the readings (40 of 467 stations left). Replaced by `is_closed` (station neither renting nor returning);
  check `stale_share` renamed `closed_share` (warning above 0.1). On the same polls: 459 station-days instead of 40.
- New test `test_closed_station_left_out` (7 tests).
