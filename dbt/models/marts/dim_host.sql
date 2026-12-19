-- One row per host. A host can own many listings; host attributes are
-- repeated on each listing, so we keep the most recently scraped copy.
with ranked as (
    select
        *,
        row_number() over (
            partition by host_id
            order by last_scraped_date desc nulls last, listing_id
        ) as rn
    from {{ ref('stg_listings') }}
)

select
    host_id,
    host_since,
    host_is_superhost,
    host_identity_verified,
    host_response_rate,
    host_acceptance_rate,
    calculated_host_listings_count                as host_listing_count,
    snapshot_date
from ranked
where rn = 1
