-- BQ10 (new, uses dim_date) - How do cyclist crashes evolve per year, and how severe are they?
select
    d.year,
    sum(f.crash_count) as crashes,
    sum(f.crash_severe_count) as severe_crashes,
    round(100.0 * sum(f.crash_severe_count) / sum(f.crash_count), 1) as pct_severe
from {{ ref('fact_segment_bikeability') }} as f
join {{ ref('dim_date') }} as d using (date_key)
group by d.year
order by d.year
