# Data Dictionary — Cyclability Index of Lyon (production zone, schema `prod`)

PostgreSQL 16 + PostGIS. Geometries in Lambert-93 (EPSG:2154, metres).

## fact_segment_bikeability
Grain: **one OSM road segment (version) × one analysis period**. PK (`period_key`, `segment_key`).

| Column | Type | Description |
|---|---|---|
| period_key | SMALLINT FK → dim_period | Build/window the measures belong to |
| segment_key | BIGINT FK → dim_segment | Segment version valid during the build |
| area_key | SMALLINT FK → dim_area | Commune / arrondissement containing the segment midpoint |
| infra_key | SMALLINT FK → dim_infrastructure | Harmonised cycle infrastructure (Grand Lyon type wins over OSM when both exist) |
| crash_count | SMALLINT | BAAC crashes involving a cyclist (bike or e-bike) snapped to the segment (≤ 25 m), within the period's crash window |
| crash_severe_count | SMALLINT | Of which a cyclist was killed or hospitalised (grav 2 or 3) |
| crash_rate_per_km | NUMERIC(7,2) | (crash_count + 2 × crash_severe_count) / length in km |
| avg_gradient_pct | NUMERIC(4,1) | Mean absolute gradient (%), MNT 2023 sampled every 5 m |
| max_gradient_pct | NUMERIC(4,1) | Steepest 20 m stretch (%) |
| car_daily_flow | INTEGER, nullable | Mean weekday motor-vehicle flow from the matched Criter sensor; NULL if no sensor |
| velov_station_count | SMALLINT | Vélo'v stations within 300 m |
| avg_bikes_available | NUMERIC(5,1), nullable | Mean bikes available across those stations over the Vélo'v window |
| avg_docks_available | NUMERIC(5,1), nullable | Mean free docks across those stations |
| avg_daily_departures | NUMERIC(6,1), nullable | Estimated rentals/day (sum of bike-count drops between 15-min polls) |
| bike_parking_spaces | SMALLINT | Bike parking capacity within 150 m |
| pump_count | SMALLINT | Self-service pumps within 300 m |
| sources_agree | BOOLEAN, nullable | TRUE if OSM and Grand Lyon give the same infra type; NULL if the segment is in neither |
| s_infra | NUMERIC(4,3) | Infra component (0–1) = dim_infrastructure.protection_score |
| s_safety | NUMERIC(4,3) | 1 − min(crash_rate_per_km / P95, 1) |
| s_traffic | NUMERIC(4,3) | 1 − min(flow / 20 000, 1) × (1 if maxspeed ≥ 50 else 0.6); flow defaults by road class when NULL |
| s_slope | NUMERIC(4,3) | 1 − min(avg_gradient_pct / 8, 1) |
| s_services | NUMERIC(4,3) | 0.5·min(stations/3,1) + 0.35·min(parking/20,1) + 0.15·min(pumps,1) |
| bikeability_index | NUMERIC(5,1) | 100 × (0.30 s_infra + 0.25 s_safety + 0.15 s_traffic + 0.15 s_slope + 0.15 s_services) |

## dim_segment — SCD Type 2
| Column | Type | Description |
|---|---|---|
| segment_key | BIGSERIAL PK | Surrogate key (one per version) |
| osm_way_id | BIGINT | OSM way id (natural key) |
| street_name | VARCHAR(120) | OSM `name` |
| highway_class | VARCHAR(30) | OSM `highway` (primary, residential, cycleway…) |
| surface | VARCHAR(30) | OSM `surface` (asphalt, sett, paving_stones…) |
| maxspeed_kmh | SMALLINT | OSM `maxspeed` |
| is_lit | BOOLEAN | OSM `lit` |
| is_oneway | BOOLEAN | OSM `oneway` |
| bike_contraflow | BOOLEAN | `oneway:bicycle=no` |
| length_m | NUMERIC(8,1) | Length in metres |
| geom | geometry(LineString,2154) | Segment geometry |
| attr_hash | CHAR(32) | MD5 of tracked attributes; a change triggers a new version |
| valid_from / valid_to | DATE | Validity interval (open version: 9999-12-31) |
| is_current | BOOLEAN | Current version flag |

## dim_infrastructure — Static
| Column | Type | Description |
|---|---|---|
| infra_key | SMALLINT PK | Surrogate key |
| infra_code | VARCHAR(20) | NONE, SHARED_CALM, BUS_BIKE, CONTRAFLOW, LANE, TRACK, GREENWAY |
| label_en / label_fr | VARCHAR(60) | Labels |
| is_separated | BOOLEAN | Physically separated from motor traffic |
| protection_score | NUMERIC(3,2) | Expert score 0–1 used as s_infra |
| osm_rule | TEXT | OSM tag rule mapping to this type |
| grandlyon_values | TEXT | Grand Lyon `type_amenagement` values mapping to this type |

## dim_area — SCD Type 1
| Column | Type | Description |
|---|---|---|
| area_key | SMALLINT PK | Surrogate key |
| insee_code | CHAR(5) | INSEE code (69381–69389 Lyon arrondissements, others communes) |
| area_name | VARCHAR(80) | Name |
| area_type | VARCHAR(15) | `arrondissement` or `commune` |
| geom | geometry(MultiPolygon,2154) | Boundary |
| updated_at | TIMESTAMPTZ | Last overwrite |

## dim_period — Static
| Column | Type | Description |
|---|---|---|
| period_key | SMALLINT PK | Build id |
| label | VARCHAR(40) | e.g. `2026-12 build` |
| crash_from / crash_to | DATE | BAAC window (2019-01-01 → 2024-12-31) |
| velov_from / velov_to | DATE | Vélo'v collection window averaged |
| osm_snapshot | DATE | OSM extract date |
| built_at | TIMESTAMPTZ | Build time |

## dq_crash_reject (data-quality side table)
| Column | Type | Description |
|---|---|---|
| period_key | SMALLINT FK | Build |
| num_acc | VARCHAR(12) | BAAC accident id |
| reason | VARCHAR(30) | `no_segment_25m`, `null_coords`, `commune_only` (BAAC gives only the commune), `outside_metropole` |
| lat / lon | NUMERIC(9,6) | Original coordinates |
