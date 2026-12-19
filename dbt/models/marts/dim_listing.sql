-- One row per listing, with descriptive attributes from the latest snapshot.
-- price is the listed nightly price at scrape time (local currency).
select
    listing_id,
    host_id,
    md5(neighbourhood)                  as neighbourhood_key,
    listing_name,
    property_type,
    room_type,
    accommodates,
    bedrooms,
    beds,
    bathrooms,
    bathrooms_text,
    latitude,
    longitude,
    price,
    minimum_nights,
    maximum_nights,
    is_instant_bookable,
    license is not null                 as has_license,
    number_of_reviews,
    review_scores_rating,
    first_review_date,
    last_review_date,
    snapshot_date
from {{ ref('stg_listings') }}
