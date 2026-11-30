-- BQ4 - (Planners) Where should the Métropole invest first?
-- Low-scoring streets with a high Vélo'v demand nearby: high demand, poor conditions.
-- (Project 1 also showed the car flow of each street: data not loaded yet.)
select
    street_name,
    highway_class,
    infra_code,
    round(sum(length_m)) as length_m,
    round(sum(bikeability_index * length_m) / sum(length_m), 1) as street_index,
    round(avg(avg_daily_departures), 1) as velov_departures_per_day,
    round((100 - sum(bikeability_index * length_m) / sum(length_m)) * avg(avg_daily_departures) / 100, 1)
        as priority_score
from {{ ref('segment_index') }}
where avg_daily_departures is not null and street_name is not null
group by street_name, highway_class, infra_code
having sum(length_m) >= 200
order by priority_score desc
limit 10
