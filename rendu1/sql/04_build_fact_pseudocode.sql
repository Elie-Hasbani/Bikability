-- =====================================================================
-- Staging -> Production: how one period of fact_segment_bikeability is built
-- PSEUDOCODE SQL (PostGIS). Staging tables are described in the README;
-- they are not created in this project (implementation is Project 2).
-- All geometries are reprojected to EPSG:2154 (metres) in staging.
-- :p = period_key of the build
-- =====================================================================

-- 0. BAAC: each year is 4 separate CSV files (caract-YYYY, lieux-YYYY, vehicules-YYYY, usagers-YYYY).
--    Staging loads each yearly file into its table with a `year` column, then:
--    stg.crash_cyclist = caract JOIN vehicules USING (Num_Acc) JOIN usagers USING (Num_Acc, id_vehicule)
--                        WHERE catv IN ('01','80') AND dep = '69' AND an BETWEEN 2019 AND 2024
--                        (one row per crash, is_severe = any cyclist grav IN (2,3))

-- 1. Crashes -> segments  (BAAC lat/long, cyclist involved: catv IN ('01','80'))
--    nearest current segment within 25 m; tie-break on street-name similarity
CREATE TEMP TABLE crash_match AS
SELECT DISTINCT ON (c.num_acc)
       c.num_acc, s.segment_key, c.is_severe
FROM stg.crash_cyclist c                                   -- one row per crash, is_severe = any cyclist grav IN (2,3)
JOIN prod.dim_segment s
  ON s.is_current AND ST_DWithin(s.geom, c.geom, 25)
ORDER BY c.num_acc,
         ST_Distance(s.geom, c.geom),
         similarity(lower(s.street_name), lower(c.adr)) DESC; -- pg_trgm

INSERT INTO prod.dq_crash_reject (period_key, num_acc, reason, lat, lon)
SELECT :p, c.num_acc,
       CASE WHEN c.geom IS NULL THEN 'null_coords'
            WHEN c.commune_only THEN 'commune_only'
            WHEN NOT ST_Within(c.geom, (SELECT ST_Union(geom) FROM prod.dim_area)) THEN 'outside_metropole'
            ELSE 'no_segment_25m' END,
       c.lat, c.lon
FROM stg.crash_cyclist c
WHERE c.num_acc NOT IN (SELECT num_acc FROM crash_match);

-- 2. Grand Lyon lanes -> segments  (share of segment length inside a 10 m lane buffer)
CREATE TEMP TABLE gl_match AS
SELECT s.segment_key, g.infra_key AS gl_infra_key,
       ST_Length(ST_Intersection(s.geom, ST_Buffer(g.geom, 10))) / ST_Length(s.geom) AS coverage
FROM prod.dim_segment s
JOIN stg.grandlyon_lane g ON s.is_current AND ST_Intersects(s.geom, ST_Buffer(g.geom, 10))
WHERE abs(degrees(ST_Azimuth(ST_StartPoint(s.geom), ST_EndPoint(s.geom))
                - ST_Azimuth(ST_StartPoint(g.geom), ST_EndPoint(g.geom)))) % 180 < 20;  -- same direction

-- 3. Vélo'v (stations within 300 m) — measures pre-aggregated per station in staging
--    stg.velov_station_stats: avg_bikes, avg_docks, avg_daily_departures over the period window
-- 4. Parking (150 m), pumps (300 m), Criter sensor (nearest within 30 m), slope (stg.segment_slope)

INSERT INTO prod.fact_segment_bikeability (...)
SELECT :p, s.segment_key, a.area_key,
       COALESCE(gl.gl_infra_key, osm.infra_key)                       AS infra_key,   -- official source wins
       count(cm.num_acc), count(cm.num_acc) FILTER (WHERE cm.is_severe),
       (count(cm.num_acc) + 2 * count(cm.num_acc) FILTER (WHERE cm.is_severe)) / (s.length_m / 1000),
       sl.avg_gradient_pct, sl.max_gradient_pct,
       cr.daily_flow,
       count(DISTINCT v.station_id), avg(v.avg_bikes), avg(v.avg_docks), sum(v.avg_daily_departures),
       coalesce(sum(p.capacity), 0), count(DISTINCT pu.pump_id),
       (gl.gl_infra_key IS NULL OR gl.gl_infra_key = osm.infra_key)  AS sources_agree,
       ...                                                            -- component scores, see README §Index
FROM prod.dim_segment s
JOIN prod.dim_area a                ON ST_Within(ST_LineInterpolatePoint(s.geom, 0.5), a.geom)
JOIN stg.segment_osm_infra osm      USING (segment_key)
LEFT JOIN gl_match gl               ON gl.segment_key = s.segment_key AND gl.coverage >= 0.5
LEFT JOIN crash_match cm            ON cm.segment_key = s.segment_key
LEFT JOIN stg.segment_slope sl      USING (segment_key)
LEFT JOIN stg.criter_segment cr     USING (segment_key)
LEFT JOIN stg.velov_station_stats v ON ST_DWithin(s.geom, v.geom, 300)
LEFT JOIN stg.bike_parking p        ON ST_DWithin(s.geom, p.geom, 150)
LEFT JOIN stg.bike_pump pu          ON ST_DWithin(s.geom, pu.geom, 300)
WHERE s.is_current
GROUP BY ...;
