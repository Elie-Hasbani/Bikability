-- Vélo'v readings exported from MongoDB, in local time, with the state of the station.
select
    station_id,
    polled_at,
    (polled_at at time zone 'Europe/Paris')::date as day,
    extract(hour from polled_at at time zone 'Europe/Paris')::int as hour,
    extract(isodow from polled_at at time zone 'Europe/Paris')::int as day_of_week,
    bikes,
    docks,
    coalesce(not is_renting and not is_returning, false) as is_closed,
    bikes = 0 as is_empty,
    docks = 0 as is_full
from {{ source('bronze', 'velov_status_readings') }}
