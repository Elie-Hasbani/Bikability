{{ config(severity='warn') }}
-- Crashes whose street is not in the OSM layer (motorway, bicycle=no...): reported, not loaded.
select num_acc, crash_year, road_name
from {{ source('bronze', 'baac_crashes') }}
where osm_way_id is null
