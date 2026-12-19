-- One row per Bangkok district (Inside Airbnb "neighbourhood_cleansed").
select distinct
    md5(neighbourhood)    as neighbourhood_key,
    neighbourhood         as neighbourhood_name
from {{ ref('stg_listings') }}
where neighbourhood is not null
