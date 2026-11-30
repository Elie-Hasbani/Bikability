-- Every crash of silver is counted once in the fact table (no crash lost in a join).
select s.crash_year, s.crashes, coalesce(g.crashes, 0) as gold_crashes
from (select crash_year, count(*) as crashes from {{ ref('stg_crashes') }} group by crash_year) as s
left join (select crash_year, sum(crash_count) as crashes
           from {{ ref('fact_segment_bikeability') }} group by crash_year) as g using (crash_year)
where s.crashes <> coalesce(g.crashes, 0)
