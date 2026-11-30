-- One row per segment x day.
select date_key, segment_key, count(*) as n
from {{ ref('fact_segment_velov') }}
group by date_key, segment_key
having count(*) > 1
