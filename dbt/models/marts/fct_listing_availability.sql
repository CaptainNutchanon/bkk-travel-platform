-- Grain: one row per listing per calendar date (about 365 days ahead
-- of the snapshot). Answers "how many nights are open / blocked?".
select
    c.listing_id,
    to_char(c.calendar_date, 'YYYYMMDD')::int   as date_key,
    l.host_id,
    md5(l.neighbourhood)                        as neighbourhood_key,
    c.is_available,
    c.minimum_nights,
    c.maximum_nights,
    c.snapshot_date
from {{ ref('stg_calendar') }} as c
join {{ ref('stg_listings') }} as l
    on l.listing_id = c.listing_id
