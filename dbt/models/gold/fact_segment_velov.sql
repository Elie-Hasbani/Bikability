{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='date_key',
    on_schema_change='fail',
    indexes=[{'columns': ['segment_key']}, {'columns': ['date_key']}],
) }}

-- Grain: one segment x one day, Vélo'v measures of the stations within 300 m.
-- Incremental: only the days reloaded in bronze since the last build are recomputed, each day
-- replaced as a whole (delete+insert on date_key).
with days as (
    select * from {{ ref('stg_velov_segment_days') }}
    {% if is_incremental() %}
    where day in (
        select distinct day from {{ ref('stg_velov_segment_days') }}
        where loaded_at > (select coalesce(max(loaded_at), '1900-01-01') from {{ this }})
    )
    {% endif %}
)

select
    dd.date_key,
    ds.segment_key,
    v.velov_station_count::integer as velov_station_count,
    v.avg_bikes,
    v.avg_docks,
    v.avg_daily_departures,
    v.loaded_at
from days as v
join {{ ref('dim_date') }} as dd on dd.full_date = v.day
join {{ ref('dim_segment') }} as ds
    on ds.osm_way_id = v.osm_way_id and v.day between ds.valid_from and ds.valid_to
