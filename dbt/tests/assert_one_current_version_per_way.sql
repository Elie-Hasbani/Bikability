-- SCD 2: at most one current version per OSM way, and valid_from <= valid_to.
select osm_way_id, count(*) filter (where is_current) as current_versions,
       count(*) filter (where valid_from > valid_to) as bad_ranges
from {{ ref('dim_segment') }}
group by osm_way_id
having count(*) filter (where is_current) > 1 or count(*) filter (where valid_from > valid_to) > 0
