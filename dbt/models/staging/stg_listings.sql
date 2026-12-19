-- One row per listing from the latest raw snapshot, with proper data types.
-- Raw columns are all text; empty strings become NULL here.
with source as (
    select *
    from {{ source('raw', 'listings') }}
    where _snapshot_date = (select max(_snapshot_date) from {{ source('raw', 'listings') }})
)

select
    nullif(id, '')::bigint                                   as listing_id,
    nullif(host_id, '')::bigint                              as host_id,
    nullif(name, '')                                         as listing_name,
    nullif(neighbourhood_cleansed, '')                       as neighbourhood,
    nullif(latitude, '')::numeric(9, 6)                      as latitude,
    nullif(longitude, '')::numeric(9, 6)                     as longitude,
    nullif(property_type, '')                                as property_type,
    nullif(room_type, '')                                    as room_type,
    nullif(accommodates, '')::int                            as accommodates,
    nullif(bathrooms, '')::numeric(4, 1)                     as bathrooms,
    nullif(bathrooms_text, '')                               as bathrooms_text,
    nullif(bedrooms, '')::numeric(4, 1)                      as bedrooms,
    nullif(beds, '')::numeric(4, 1)                          as beds,
    -- price looks like "$1,338.49" (local currency per Inside Airbnb)
    nullif(replace(replace(price, '$', ''), ',', ''), '')::numeric(12, 2) as price,
    nullif(minimum_nights, '')::int                          as minimum_nights,
    nullif(maximum_nights, '')::int                          as maximum_nights,
    case has_availability when 't' then true when 'f' then false end as has_availability,
    nullif(availability_365, '')::int                        as availability_365,
    nullif(number_of_reviews, '')::int                       as number_of_reviews,
    nullif(number_of_reviews_ltm, '')::int                   as number_of_reviews_ltm,
    nullif(first_review, '')::date                           as first_review_date,
    nullif(last_review, '')::date                            as last_review_date,
    nullif(review_scores_rating, '')::numeric(3, 2)          as review_scores_rating,
    nullif(reviews_per_month, '')::numeric(8, 2)             as reviews_per_month,
    nullif(estimated_occupancy_l365d, '')::int               as estimated_occupancy_l365d,
    nullif(estimated_revenue_l365d, '')::numeric(14, 2)      as estimated_revenue_l365d,
    case instant_bookable when 't' then true when 'f' then false end as is_instant_bookable,
    nullif(license, '')                                      as license,
    -- host attributes (kept here; split into dim_host in marts)
    nullif(host_since, '')::date                             as host_since,
    case host_is_superhost when 't' then true when 'f' then false end as host_is_superhost,
    case host_identity_verified when 't' then true when 'f' then false end as host_identity_verified,
    nullif(replace(host_response_rate, '%', ''), '')::numeric / 100   as host_response_rate,
    nullif(replace(host_acceptance_rate, '%', ''), '')::numeric / 100 as host_acceptance_rate,
    nullif(host_listings_count, '')::int                     as host_listings_count,
    nullif(calculated_host_listings_count, '')::int          as calculated_host_listings_count,
    nullif(last_scraped, '')::date                           as last_scraped_date,
    _snapshot_date::date                                     as snapshot_date
from source
