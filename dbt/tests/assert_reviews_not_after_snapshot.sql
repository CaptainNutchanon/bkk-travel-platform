-- A review cannot be dated after the scrape. Scraping takes a few days
-- after the snapshot date, so we allow 7 days.
select f.review_id, d.full_date, f.snapshot_date
from {{ ref('fct_reviews') }} as f
join {{ ref('dim_date') }} as d on d.date_key = f.date_key
where d.full_date > f.snapshot_date + interval '7 days'
