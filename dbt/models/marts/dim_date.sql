-- One row per calendar day, covering every review date and every calendar date.
with bounds as (
    select
        least(
            (select min(review_date) from {{ ref('stg_reviews') }}),
            (select min(calendar_date) from {{ ref('stg_calendar') }})
        ) as min_date,
        greatest(
            (select max(review_date) from {{ ref('stg_reviews') }}),
            (select max(calendar_date) from {{ ref('stg_calendar') }})
        ) as max_date
),

days as (
    select generate_series(min_date, max_date, interval '1 day')::date as full_date
    from bounds
)

select
    to_char(full_date, 'YYYYMMDD')::int            as date_key,
    full_date,
    extract(year from full_date)::int              as year,
    extract(quarter from full_date)::int           as quarter,
    extract(month from full_date)::int             as month,
    to_char(full_date, 'FMMonth')                  as month_name,
    extract(isodow from full_date)::int            as day_of_week,  -- 1 = Monday
    to_char(full_date, 'FMDay')                    as day_name,
    extract(isodow from full_date) in (6, 7)       as is_weekend
from days
