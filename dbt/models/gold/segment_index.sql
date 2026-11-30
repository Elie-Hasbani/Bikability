{{ config(indexes=[
    {'columns': ['segment_key'], 'unique': true},
    {'columns': ['osm_way_id'], 'unique': true},
    {'columns': ['street_name']},
]) }}

-- Bikeability index, one row per current street segment, computed from the facts and the
-- dimensions (it is not a fact measure: it combines both facts over their whole time window).
-- Five parts scored 0-1, weighted by var('index_weights'), index = 100 x weighted mean.
{%- set w = var('index_weights') %}
{%- set car_free = "('cycleway', 'path', 'footway', 'pedestrian', 'bridleway', 'track', 'steps')" %}

with segments as (
    select * from {{ ref('dim_segment') }} where is_current
),

-- median tagged speed limit of each road type, for the segments without a maxspeed tag
class_speed as (
    select highway_class, percentile_disc(0.5) within group (order by maxspeed) as class_maxspeed
    from segments
    where maxspeed is not null
    group by highway_class
),

-- crashes of every version of the way, all BAAC years loaded
crashes as (
    select d.osm_way_id,
           sum(f.crash_count) as crashes,
           sum(f.crash_severe_count) as severe_crashes
    from {{ ref('fact_segment_bikeability') }} as f
    join {{ ref('dim_segment') }} as d using (segment_key)
    group by d.osm_way_id
),

velov as (
    select d.osm_way_id,
           max(v.velov_station_count) as velov_station_count,
           round(avg(v.avg_daily_departures), 1) as avg_daily_departures,
           count(distinct v.date_key) as velov_days
    from {{ ref('fact_segment_velov') }} as v
    join {{ ref('dim_segment') }} as d using (segment_key)
    group by d.osm_way_id
),

infra as (
    select infra_code, coalesce(protection_score, 0) as protection, coalesce(is_separated, false) as is_separated
    from {{ ref('dim_infrastructure') }}
),

inputs as (
    select
        s.segment_key,
        s.osm_way_id,
        s.street_name,
        s.highway_class,
        s.length_m,
        s.surface,
        s.maxspeed,
        coalesce(s.maxspeed, cs.class_maxspeed) as maxspeed_used,
        s.osm_infra_code,
        l.gl_infra_code,
        coalesce(l.gl_coverage, 0) as gl_coverage,
        l.sources_agree,
        -- the official Grand Lyon type wins where it covers most of the street
        case when l.gl_coverage >= 0.5 then l.gl_infra_code else s.osm_infra_code end as infra_code,
        case when l.gl_coverage >= 0.5 then 'grandlyon' else 'osm' end as infra_source,
        io.protection as osm_protection,
        ig.protection as gl_protection,
        coalesce(c.crashes, 0) as crashes,
        coalesce(c.severe_crashes, 0) as severe_crashes,
        coalesce(v.velov_station_count, 0) as velov_station_count,
        v.avg_daily_departures,
        coalesce(v.velov_days, 0) as velov_days
    from segments as s
    left join class_speed as cs using (highway_class)
    left join {{ ref('stg_grandlyon_lanes') }} as l using (osm_way_id)
    left join infra as io on io.infra_code = s.osm_infra_code
    left join infra as ig on ig.infra_code = l.gl_infra_code
    left join crashes as c using (osm_way_id)
    left join velov as v using (osm_way_id)
),

scored as (
    select
        i.*,
        e.is_separated,
        round((i.crashes + 2 * i.severe_crashes) / greatest(i.length_m / 1000.0, 0.1), 3) as crash_density_per_km,
        -- infrastructure: protection score, blended with the Grand Lyon lane by its coverage
        case when i.gl_infra_code is null then coalesce(i.osm_protection, 0)
             else i.gl_coverage * coalesce(i.gl_protection, 0)
                  + (1 - i.gl_coverage) * coalesce(i.osm_protection, 0) end as s_infra,
        -- safety: exponential decay of the weighted crash density
        exp(-((i.crashes + 2 * i.severe_crashes) / greatest(i.length_m / 1000.0, 0.1))
            / {{ var('safety_reference_density') }}) as s_safety,
        -- traffic exposure: car-free ways and separated facilities are safe from cars,
        -- otherwise the speed limit (tagged, or the median of the road type)
        case when i.highway_class in {{ car_free }} or e.is_separated then 1.0
             when i.maxspeed_used is null then 0.35
             when i.maxspeed_used <= 20 then 1.0
             when i.maxspeed_used <= 30 then 0.75
             when i.maxspeed_used <= 50 then 0.35
             when i.maxspeed_used <= 70 then 0.1
             else 0.0 end as s_traffic,
        -- services: Vélo'v stations within 300 m, 3 or more = full score
        least(i.velov_station_count, 3) / 3.0 as s_services,
        -- surface: untagged roads are assumed paved, untagged paths count half
        case when i.surface in ('asphalt', 'paved', 'concrete', 'concrete:plates', 'paving_stones', 'chipseal') then 1.0
             when i.surface in ('sett', 'cobblestone', 'unhewn_cobblestone', 'compacted', 'fine_gravel', 'wood',
                                'metal', 'bricks') then 0.5
             when i.surface is null and i.highway_class not in {{ car_free }} then 1.0
             when i.surface is null then 0.5
             else 0.2 end as s_surface
    from inputs as i
    left join infra as e on e.infra_code = i.infra_code
)

select
    segment_key,
    osm_way_id,
    street_name,
    highway_class,
    length_m,
    infra_code,
    infra_source,
    is_separated,
    osm_infra_code,
    gl_infra_code,
    round(gl_coverage::numeric, 3) as gl_coverage,
    sources_agree,
    maxspeed,
    maxspeed_used,
    surface,
    crashes,
    severe_crashes,
    crash_density_per_km,
    velov_station_count,
    avg_daily_departures,
    velov_days,
    round(s_infra::numeric, 4) as s_infra,
    round(s_safety::numeric, 4) as s_safety,
    round(s_traffic::numeric, 4) as s_traffic,
    round(s_services::numeric, 4) as s_services,
    round(s_surface::numeric, 4) as s_surface,
    round((100 * ({{ w['infra'] }} * s_infra + {{ w['safety'] }} * s_safety + {{ w['traffic'] }} * s_traffic
                  + {{ w['services'] }} * s_services + {{ w['surface'] }} * s_surface)
           / ({{ w['infra'] }} + {{ w['safety'] }} + {{ w['traffic'] }} + {{ w['services'] }} + {{ w['surface'] }})
          )::numeric, 2) as bikeability_index
from scored
