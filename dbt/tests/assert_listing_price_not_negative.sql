-- Singular test: returns rows that break the rule. Zero rows = PASS.
select listing_id, price
from {{ ref('dim_listing') }}
where price < 0
