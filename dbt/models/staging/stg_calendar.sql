-- One row per listing per future date, from the latest raw snapshot.
-- Note: this snapshot's calendar has no price column; prices come from listings.
with source as (
    select *
    from {{ source('raw', 'calendar') }}
    where _snapshot_date = (select max(_snapshot_date) from {{ source('raw', 'calendar') }})
)

select
    nullif(listing_id, '')::bigint                    as listing_id,
    nullif(date, '')::date                            as calendar_date,
    case available when 't' then true when 'f' then false end as is_available,
    nullif(minimum_nights, '')::int                   as minimum_nights,
    nullif(maximum_nights, '')::int                   as maximum_nights,
    _snapshot_date::date                              as snapshot_date
from source
