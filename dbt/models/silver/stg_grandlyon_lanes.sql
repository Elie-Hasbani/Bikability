-- Grand Lyon cycle lanes per OSM way, with the coverage share clamped to [0, 1].
select
    osm_way_id,
    upper(gl_infra_code) as gl_infra_code,
    least(greatest(coalesce(gl_coverage, 0), 0), 1) as gl_coverage,
    coalesce(gl_calm_zone, false) as gl_calm_zone,
    upper(osm_infra_code) as osm_infra_code,
    sources_agree
from {{ source('bronze', 'grandlyon_segment_lanes') }}
