-- BQ8 (continued) - Crash match rate: BAAC crashes attached to a street vs off the network.
select
    coalesce(crash_year::text, 'all years') as crash_year,
    count(*) as crashes_in_baac,
    count(osm_way_id) as attached_to_a_street,
    count(*) - count(osm_way_id) as off_network,
    round(100.0 * count(osm_way_id) / count(*), 1) as match_rate_pct
from {{ source('bronze', 'baac_crashes') }}
group by rollup (crash_year)
order by grouping(crash_year), crash_year
