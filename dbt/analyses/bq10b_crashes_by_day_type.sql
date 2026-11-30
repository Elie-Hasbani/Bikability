-- BQ10 (continued) - Are crashes more frequent on working days, weekends or public holidays?
-- Crashes per day of each type over the BAAC years loaded.
with days as (
    select date_key,
           case when is_public_holiday then 'public holiday'
                when is_weekend then 'weekend'
                else 'working day' end as day_type
    from {{ ref('dim_date') }}
    where year between (select min(crash_year) from {{ ref('fact_segment_bikeability') }})
                   and (select max(crash_year) from {{ ref('fact_segment_bikeability') }})
)
select
    d.day_type,
    count(distinct d.date_key) as days,
    coalesce(sum(f.crash_count), 0) as crashes,
    round(coalesce(sum(f.crash_count), 0)::numeric / count(distinct d.date_key), 3) as crashes_per_day
from days as d
left join {{ ref('fact_segment_bikeability') }} as f using (date_key)
group by d.day_type
order by crashes_per_day desc
