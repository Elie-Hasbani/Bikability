-- BQ7 - (Cyclists) What are the most and the least bikeable named streets?
-- Segments re-aggregated to the named street (at least 500 m long), length-weighted.
with street as (
    select street_name,
           round(sum(bikeability_index * length_m) / sum(length_m), 1) as street_index,
           round(sum(length_m)) as length_m,
           sum(crashes) as crashes
    from {{ ref('segment_index') }}
    where street_name is not null
    group by street_name
    having sum(length_m) >= 500
)
(select 'most bikeable' as list, * from street order by street_index desc, length_m desc limit 10)
union all
(select 'least bikeable' as list, * from street order by street_index, length_m desc limit 10)
