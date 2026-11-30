-- One row per segment x day x infrastructure type.
select date_key, segment_key, infra_key, count(*) as n
from {{ ref('fact_segment_bikeability') }}
group by date_key, segment_key, infra_key
having count(*) > 1
