-- BQ8 - (Data quality) How much can we trust the index?
-- Share of the length with a Grand Lyon lane where OSM and Grand Lyon agree on the type,
-- per road type, and the share of the BAAC crashes attached to a street.
select
    coalesce(highway_class, 'all streets with a Grand Lyon lane') as scope,
    round(sum(length_m) / 1000, 1) as km_with_grandlyon_lane,
    round(100.0 * sum(length_m) filter (where sources_agree) / sum(length_m), 1) as pct_sources_agree
from {{ ref('segment_index') }}
where sources_agree is not null
group by rollup (highway_class)
having sum(length_m) >= 20000 or highway_class is null
order by grouping(highway_class), highway_class
