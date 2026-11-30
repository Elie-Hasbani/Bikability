-- =====================================================================
-- Cyclability Index of Lyon — demo queries (business questions BQ1–BQ7)
-- Run against the production star schema (01_schema.sql + 02_sample_data.sql)
-- =====================================================================
SET search_path = prod, public;

-- Helper: the latest build
-- (every query filters on it so results are always for one consistent period)
CREATE OR REPLACE VIEW v_latest AS
SELECT f.*, s.street_name, s.highway_class, s.maxspeed_kmh, s.length_m,
       a.area_name, i.infra_code, i.label_en AS infra_label, i.is_separated, i.protection_score
FROM fact_segment_bikeability f
JOIN dim_segment        s USING (segment_key)
JOIN dim_area           a USING (area_key)
JOIN dim_infrastructure i USING (infra_key)
WHERE f.period_key = (SELECT max(period_key) FROM dim_period);

-- ---------------------------------------------------------------------
-- BQ1 / KPI 1 — How bikeable is each arrondissement / commune?
-- Length-weighted bikeability index (a 400 m street weighs more than a 50 m one).
-- ---------------------------------------------------------------------
SELECT area_name,
       round(sum(bikeability_index * length_m) / sum(length_m), 1) AS weighted_index,
       round(sum(length_m) / 1000, 2)                              AS km_analysed,
       rank() OVER (ORDER BY sum(bikeability_index * length_m) / sum(length_m) DESC) AS rank
FROM v_latest
GROUP BY area_name
ORDER BY rank;

-- ---------------------------------------------------------------------
-- BQ2 / KPI 2 — What share of each area's street length is physically
-- separated from cars?
-- ---------------------------------------------------------------------
SELECT area_name,
       round(100.0 * coalesce(sum(length_m) FILTER (WHERE is_separated), 0) / sum(length_m), 1)        AS pct_separated,
       round(100.0 * coalesce(sum(length_m) FILTER (WHERE infra_code = 'NONE'), 0) / sum(length_m), 1) AS pct_no_facility
FROM v_latest
GROUP BY area_name
ORDER BY pct_separated DESC;

-- ---------------------------------------------------------------------
-- BQ3 / KPI 3 — Are cyclists safer on separated tracks than on painted lanes?
-- Severe cyclist crashes per km, by infrastructure type.
-- ---------------------------------------------------------------------
SELECT infra_label,
       round(sum(length_m) / 1000, 2)                             AS km,
       sum(crash_count)                                           AS crashes,
       sum(crash_severe_count)                                    AS severe_crashes,
       round(sum(crash_severe_count) / (sum(length_m) / 1000), 2) AS severe_per_km
FROM v_latest
GROUP BY infra_label, protection_score
ORDER BY protection_score;

-- ---------------------------------------------------------------------
-- BQ4 — (Planners) Where should the Métropole invest first?
-- Low-scoring segments that are nevertheless heavily used (high Vélo'v
-- turnover nearby) and carry many cars: high demand, poor conditions.
-- ---------------------------------------------------------------------
SELECT street_name, area_name, infra_label, length_m,
       bikeability_index, avg_daily_departures, car_daily_flow,
       round((100 - bikeability_index) * coalesce(avg_daily_departures, 0) / 100, 1) AS priority_score
FROM v_latest
WHERE avg_daily_departures IS NOT NULL
ORDER BY priority_score DESC
LIMIT 10;

-- ---------------------------------------------------------------------
-- BQ5 — Which busy, fast roads have no separation between bikes and cars?
-- ---------------------------------------------------------------------
SELECT street_name, area_name, highway_class, maxspeed_kmh, car_daily_flow,
       infra_label, crash_count, bikeability_index
FROM v_latest
WHERE NOT is_separated
  AND maxspeed_kmh >= 50
  AND car_daily_flow >= 10000
ORDER BY car_daily_flow DESC;

-- ---------------------------------------------------------------------
-- BQ6 — (Cyclists) Where are the steep climbs with no Vélo'v nearby?
-- Steep = average gradient above 5 %. Useful for e-bike / station planning
-- and for cyclists choosing a route.
-- ---------------------------------------------------------------------
SELECT area_name, street_name, avg_gradient_pct, max_gradient_pct,
       velov_station_count, bikeability_index
FROM v_latest
WHERE avg_gradient_pct > 5
ORDER BY velov_station_count, avg_gradient_pct DESC;

-- ---------------------------------------------------------------------
-- BQ7 — (Cyclists) What are the most bikeable named streets in each area?
-- Segments are re-aggregated to the named street through dim_segment.
-- ---------------------------------------------------------------------
WITH street AS (
    SELECT area_name, street_name,
           round(sum(bikeability_index * length_m) / sum(length_m), 1) AS street_index,
           round(sum(length_m))                                        AS length_m
    FROM v_latest
    WHERE street_name IS NOT NULL
    GROUP BY area_name, street_name
)
SELECT area_name, street_name, street_index, length_m
FROM (SELECT street.*, row_number() OVER (PARTITION BY area_name ORDER BY street_index DESC) AS rn
      FROM street) t
WHERE rn = 1
ORDER BY street_index DESC;

-- ---------------------------------------------------------------------
-- BQ8 — (Data quality) How much can we trust the index in each area?
-- Share of length where OSM and Grand Lyon agree on infrastructure type,
-- plus the global crash-match rate (matched vs rejected crashes).
-- ---------------------------------------------------------------------
SELECT area_name,
       round(100.0 * sum(length_m) FILTER (WHERE sources_agree) /
             nullif(sum(length_m) FILTER (WHERE sources_agree IS NOT NULL), 0), 1) AS pct_sources_agree
FROM v_latest
GROUP BY area_name
ORDER BY pct_sources_agree;

SELECT (SELECT sum(crash_count) FROM v_latest)                         AS matched_crashes,
       (SELECT count(*) FROM dq_crash_reject
         WHERE period_key = (SELECT max(period_key) FROM dim_period))  AS rejected_crashes,
       round(100.0 * (SELECT sum(crash_count) FROM v_latest) /
             ((SELECT sum(crash_count) FROM v_latest) +
              (SELECT count(*) FROM dq_crash_reject
                WHERE period_key = (SELECT max(period_key) FROM dim_period))), 1) AS match_rate_pct;

-- ---------------------------------------------------------------------
-- BQ9 — (SCD Type 2) Which segments changed since the previous OSM snapshot,
-- and what did they look like before?
-- ---------------------------------------------------------------------
SELECT cur.osm_way_id, cur.street_name,
       old.maxspeed_kmh AS old_maxspeed, cur.maxspeed_kmh AS new_maxspeed,
       old.valid_from   AS old_from,     old.valid_to     AS old_to,
       cur.valid_from   AS new_from
FROM dim_segment cur
JOIN dim_segment old ON old.osm_way_id = cur.osm_way_id AND NOT old.is_current
WHERE cur.is_current;
