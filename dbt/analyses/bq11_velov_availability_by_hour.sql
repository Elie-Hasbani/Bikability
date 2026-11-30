-- BQ11 (new, from the MongoDB polls) - When are Vélo'v stations empty or full during the day?
-- Share of the open-station readings with no bike / no free dock, per local hour.
select
    hour,
    count(distinct polled_at) as polls,
    count(*) as readings,
    round(100.0 * avg(is_empty::int), 1) as pct_stations_empty,
    round(100.0 * avg(is_full::int), 1) as pct_stations_full,
    round(avg(bikes), 1) as avg_bikes_per_station
from {{ ref('stg_velov_readings') }}
where not is_closed
group by hour
order by hour
