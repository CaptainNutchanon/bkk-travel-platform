-- One row per review from the latest raw snapshot.
-- reviewer_name is left out on purpose (personal data we do not need).
with source as (
    select *
    from {{ source('raw', 'reviews') }}
    where _snapshot_date = (select max(_snapshot_date) from {{ source('raw', 'reviews') }})
)

select
    nullif(id, '')::bigint            as review_id,
    nullif(listing_id, '')::bigint    as listing_id,
    nullif(date, '')::date            as review_date,
    nullif(reviewer_id, '')::bigint   as reviewer_id,
    nullif(comments, '')              as comments,
    _snapshot_date::date              as snapshot_date
from source
