-- SQL behind the Metabase dashboard "Bangkok short-term rentals".
-- Metabase keeps its charts in its own database, so this copy lives in Git.

-- Total listings (Number)
select count(*) as listings
from marts.dim_listing;

-- Top 10 districts by listings (Row)
select
    n.neighbourhood_name as district,
    count(*)             as listings
from marts.dim_listing as l
join marts.dim_neighbourhood as n
    on n.neighbourhood_key = l.neighbourhood_key
group by n.neighbourhood_name
order by listings desc
limit 10;

-- Median price by room type (Row)
-- Listed price at scrape time; looks like THB but is not verified.
select
    room_type,
    percentile_cont(0.5) within group (order by price) as median_price
from marts.dim_listing
where price is not null
group by room_type
order by median_price desc;

-- Open nights by month, % (Line)
-- Unavailable does not mean booked: hosts can block dates.
select
    make_date(d.year, d.month, 1) as month,
    round(100.0 * avg(case when f.is_available then 1 else 0 end), 1) as open_pct
from marts.fct_listing_availability as f
join marts.dim_date as d
    on d.date_key = f.date_key
group by d.year, d.month
order by month;

-- Reviews per year (Bar)
-- Only listings in the latest snapshot; 2026 is a partial year.
select
    d.year::text as year,
    count(*)     as reviews
from marts.fct_reviews as r
join marts.dim_date as d
    on d.date_key = r.date_key
group by d.year
order by d.year;
