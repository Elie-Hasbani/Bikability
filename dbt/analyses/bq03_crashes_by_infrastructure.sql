-- BQ3 / KPI 3 - Are cyclists safer on separated tracks than on painted lanes?
-- Cyclist crashes 2021-2025 per 100 km of street, by the infrastructure of the street.
select
    i.label_en as infrastructure,
    round(sum(s.length_m) / 1000, 1) as km,
    sum(s.crashes) as crashes,
    sum(s.severe_crashes) as severe_crashes,
    round(sum(s.crashes) / (sum(s.length_m) / 100000), 1) as crashes_per_100_km,
    round(sum(s.severe_crashes) / (sum(s.length_m) / 100000), 1) as severe_per_100_km
from {{ ref('segment_index') }} as s
join {{ ref('dim_infrastructure') }} as i using (infra_code)
group by i.label_en, i.protection_score, i.infra_key
order by i.protection_score desc nulls last, i.infra_key
