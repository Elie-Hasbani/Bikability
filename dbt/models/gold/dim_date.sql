-- Calendar, one row per day from date_start_year to the end of the current year (or of the
-- latest BAAC year when it is later), with the French public holidays.
with bounds as (
    select
        make_date({{ var('date_start_year') }}, 1, 1) as first_day,
        make_date(greatest(extract(year from current_date)::int,
                           coalesce((select max(crash_year) from {{ ref('stg_crashes') }}), 0)), 12, 31) as last_day
),

days as (
    select day::date as full_date
    from bounds, generate_series(bounds.first_day, bounds.last_day, interval '1 day') as day
)

select
    to_char(d.full_date, 'YYYYMMDD')::integer as date_key,
    d.full_date,
    extract(year from d.full_date)::smallint as year,
    extract(quarter from d.full_date)::smallint as quarter,
    extract(month from d.full_date)::smallint as month,
    (array['janvier', 'février', 'mars', 'avril', 'mai', 'juin', 'juillet', 'août', 'septembre',
           'octobre', 'novembre', 'décembre'])[extract(month from d.full_date)::int] as month_name,
    extract(day from d.full_date)::smallint as day_of_month,
    extract(week from d.full_date)::smallint as iso_week,
    extract(isodow from d.full_date)::smallint as day_of_week,
    (array['lundi', 'mardi', 'mercredi', 'jeudi', 'vendredi', 'samedi', 'dimanche'])
        [extract(isodow from d.full_date)::int] as day_name,
    extract(isodow from d.full_date) >= 6 as is_weekend,
    h.holiday_date is not null as is_public_holiday,
    h.holiday_name
from days as d
left join {{ ref('french_public_holidays') }} as h on h.holiday_date = d.full_date
