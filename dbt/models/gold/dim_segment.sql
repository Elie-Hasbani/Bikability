{{ config(indexes=[
    {'columns': ['segment_key'], 'unique': true},
    {'columns': ['osm_way_id', 'valid_from', 'valid_to']},
    {'columns': ['street_name']},
]) }}

-- OSM street segments, SCD type 2, from the snapshot.
--   valid_from: the OSM extract the version first appeared in; the first version of every way is
--               valid since 1900-01-01, so that older crashes find their segment, including on a
--               way that only appears in a later extract (crashes are matched to the latest one).
--   valid_to:   the day before the next version, or the day before the way disappeared, or 9999-12-31.
--   geometry and length of the current version come from the latest extract (type 1).
with versions as (
    select
        s.*,
        row_number() over (partition by s.osm_way_id order by s.dbt_valid_from) = 1 as is_first_version,
        lead(s.osm_snapshot) over (partition by s.osm_way_id order by s.dbt_valid_from) as next_snapshot
    from {{ ref('snap_segments') }} as s
),

-- first OSM extract without the way, for ways that disappeared
extracts as (
    select distinct osm_snapshot from {{ source('bronze', 'osm_segments') }}
),

removed as (
    select w.osm_way_id, min(e.osm_snapshot) as removed_in
    from (select osm_way_id, max(osm_snapshot) as last_seen
          from {{ source('bronze', 'osm_segments') }} group by osm_way_id) as w
    join extracts as e on e.osm_snapshot > w.last_seen
    group by w.osm_way_id
)

select
    ('x' || substr(v.dbt_scd_id, 1, 15))::bit(60)::bigint as segment_key,
    v.osm_way_id,
    v.street_name,
    v.highway_class,
    v.ref,
    v.surface,
    v.maxspeed,
    v.lit,
    v.oneway,
    v.cycleway,
    v.bicycle,
    v.osm_infra_code,
    coalesce(latest.length_m, v.length_m) as length_m,
    coalesce(latest.geom_wkt, v.geom_wkt) as geom_wkt,
    v.osm_snapshot,
    case when v.is_first_version then date '1900-01-01' else v.osm_snapshot end as valid_from,
    case
        when v.next_snapshot is not null then v.next_snapshot - 1
        when v.dbt_valid_to is not null
            then greatest(v.osm_snapshot, coalesce(r.removed_in, v.dbt_valid_to::date) - 1)
        else date '9999-12-31'
    end as valid_to,
    v.dbt_valid_to is null as is_current
from versions as v
left join {{ ref('stg_osm_segments') }} as latest
    on latest.osm_way_id = v.osm_way_id and v.dbt_valid_to is null
left join removed as r on r.osm_way_id = v.osm_way_id
