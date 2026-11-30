{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='crash_year',
    on_schema_change='fail',
    indexes=[{'columns': ['segment_key']}, {'columns': ['date_key']}, {'columns': ['infra_key']}],
) }}

-- Grain: one segment x one day x one infrastructure type, crash measures from BAAC.
-- Incremental: only the BAAC years reloaded in bronze since the last build are recomputed,
-- and each of those years is replaced as a whole (delete+insert on crash_year).
-- crash_rate_per_km is not additive: recompute it from the sums when aggregating.
with crashes as (
    select * from {{ ref('stg_crashes') }}
    {% if is_incremental() %}
    where crash_year in (
        select distinct crash_year from {{ ref('stg_crashes') }}
        where loaded_at > (select coalesce(max(loaded_at), '1900-01-01') from {{ this }})
    )
    {% endif %}
)

select
    dd.date_key,
    ds.segment_key,
    di.infra_key,
    c.crash_year,
    count(*)::integer as crash_count,
    (count(*) filter (where c.is_severe))::integer as crash_severe_count,
    round(count(*) * 1000.0 / nullif(ds.length_m, 0), 3) as crash_rate_per_km,
    max(c.loaded_at) as loaded_at
from crashes as c
join {{ ref('dim_date') }} as dd on dd.full_date = c.crash_date
join {{ ref('dim_segment') }} as ds
    on ds.osm_way_id = c.osm_way_id and c.crash_date between ds.valid_from and ds.valid_to
join {{ ref('dim_infrastructure') }} as di on di.infra_code = c.infra_code
group by dd.date_key, ds.segment_key, di.infra_key, c.crash_year, ds.length_m
