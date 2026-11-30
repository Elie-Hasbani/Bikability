-- Range check: 0 <= severe crashes <= crashes, rate never negative.
select *
from {{ ref('fact_segment_bikeability') }}
where crash_count < 1 or crash_severe_count < 0 or crash_severe_count > crash_count or crash_rate_per_km < 0
