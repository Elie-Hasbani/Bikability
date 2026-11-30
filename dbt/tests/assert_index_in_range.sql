-- Range check: every part of the index between 0 and 1, the index between 0 and 100.
select segment_key, s_infra, s_safety, s_traffic, s_services, s_surface, bikeability_index
from {{ ref('segment_index') }}
where bikeability_index not between 0 and 100
   or s_infra not between 0 and 1 or s_safety not between 0 and 1 or s_traffic not between 0 and 1
   or s_services not between 0 and 1 or s_surface not between 0 and 1
