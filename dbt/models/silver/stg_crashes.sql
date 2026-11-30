-- Cyclist crashes attached to an OSM way. Crashes off the cycling network (their street is not
-- in the OSM layer: motorway, bicycle=no...) stay in bronze and are reported by a warning test.
select
    num_acc,
    crash_year,
    crash_date,
    osm_way_id,
    road_name,
    upper(infra_code) as infra_code,
    coalesce(is_severe, false) as is_severe,
    distance_m,
    loaded_at
from {{ source('bronze', 'baac_crashes') }}
where osm_way_id is not null
