-- Street segments of the most recent OSM extract: the input of the segment snapshot (SCD 2).
with latest as (
    select max(osm_snapshot) as osm_snapshot from {{ source('bronze', 'osm_segments') }}
)

select
    s.osm_way_id,
    nullif(trim(s.street_name), '') as street_name,
    s.highway_class,
    s.ref,
    s.surface,
    s.maxspeed,
    s.lit,
    s.oneway,
    s.cycleway,
    s.bicycle,
    coalesce(s.osm_infra_code, 'N/A') as osm_infra_code,
    s.length_m,
    s.geom_wkt,
    s.osm_snapshot
from {{ source('bronze', 'osm_segments') }} as s
join latest using (osm_snapshot)
