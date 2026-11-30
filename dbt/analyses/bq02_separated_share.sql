-- BQ2 / KPI 2 - What share of the streets open to cars is separated from them, or has no facility?
-- Per road type, length-weighted.
select
    coalesce(highway_class, 'all these road types') as highway_class,
    round(sum(length_m) / 1000, 1) as km,
    round(100.0 * coalesce(sum(length_m) filter (where is_separated), 0) / sum(length_m), 1) as pct_separated,
    round(100.0 * coalesce(sum(length_m) filter (where infra_code = 'MIXED_TRAFFIC'), 0) / sum(length_m), 1)
        as pct_no_facility
from {{ ref('segment_index') }}
where highway_class in ('primary', 'secondary', 'tertiary', 'trunk', 'residential', 'unclassified', 'living_street')
group by rollup (highway_class)
order by grouping(highway_class), highway_class
