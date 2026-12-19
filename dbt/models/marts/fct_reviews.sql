-- Grain: one row per guest review. Review text stays in staging.
select
    r.review_id,
    r.listing_id,
    to_char(r.review_date, 'YYYYMMDD')::int     as date_key,
    l.host_id,
    md5(l.neighbourhood)                        as neighbourhood_key,
    r.reviewer_id,
    r.snapshot_date
from {{ ref('stg_reviews') }} as r
join {{ ref('stg_listings') }} as l
    on l.listing_id = r.listing_id
