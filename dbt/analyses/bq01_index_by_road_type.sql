-- BQ1 / KPI 1 - How bikeable is each type of road, and how do they rank?
-- Length-weighted bikeability index (a 400 m street weighs more than a 50 m one).
-- Project 1 grouped by area (dim_area); the project groups by OSM road type instead.
select
    highway_class,
    round(sum(bikeability_index * length_m) / sum(length_m), 1) as weighted_index,
    round(sum(length_m) / 1000, 1) as km,
    rank() over (order by sum(bikeability_index * length_m) / sum(length_m) desc) as rank
from {{ ref('segment_index') }}
group by highway_class
having sum(length_m) >= 10000   -- road types with at least 10 km
order by rank
