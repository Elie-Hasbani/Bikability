-- Every Vélo'v station day computed by the pipeline is backed by at least as many open-station
-- readings exported from MongoDB (the export runs after the station days are computed).
select d.station_id, d.day, d.n_polls, count(r.polled_at) as readings
from {{ source('bronze', 'velov_station_days') }} as d
left join {{ ref('stg_velov_readings') }} as r
    on r.station_id = d.station_id and r.day = d.day and not r.is_closed
group by d.station_id, d.day, d.n_polls
having count(r.polled_at) < d.n_polls
