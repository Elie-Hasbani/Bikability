-- Vélo'v measures per OSM way and day: the stations within 300 m of the way, summed.
select
    p.osm_way_id,
    d.day,
    count(distinct d.station_id) as velov_station_count,
    round(sum(d.avg_bikes)::numeric, 2) as avg_bikes,
    round(sum(d.avg_docks)::numeric, 2) as avg_docks,
    round(sum(d.daily_departures)::numeric, 2) as avg_daily_departures,
    max(d.loaded_at) as loaded_at
from {{ source('bronze', 'velov_station_segments') }} as p
join {{ source('bronze', 'velov_station_days') }} as d using (station_id)
group by p.osm_way_id, d.day
