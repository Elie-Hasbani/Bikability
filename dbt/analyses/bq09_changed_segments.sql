-- BQ9 - (SCD 2) Which segments changed since the previous OSM extract, and how?
select
    cur.osm_way_id,
    cur.street_name,
    old.street_name as old_name,
    old.osm_infra_code as old_infra, cur.osm_infra_code as new_infra,
    old.maxspeed as old_maxspeed, cur.maxspeed as new_maxspeed,
    old.valid_from as old_from, old.valid_to as old_to, cur.valid_from as new_from
from {{ ref('dim_segment') }} as cur
join {{ ref('dim_segment') }} as old on old.osm_way_id = cur.osm_way_id and not old.is_current
where cur.is_current
order by cur.valid_from desc, cur.osm_way_id
limit 20
