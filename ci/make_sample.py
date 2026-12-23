"""Make a tiny MADE-UP dataset so CI can test the pipeline without real data.

Nothing here comes from Inside Airbnb. The files have the same names, folders
and text-only columns as the output of ingest/download.py, so ingest/load_raw.py
and dbt can use them without any change.

The snapshot date is 2020-01-01 on purpose: it is older than any real snapshot,
and staging reads only the newest one, so sample rows can never replace real
data in the marts.

Usage:
    python ci/make_sample.py --out data/ci_sample
"""

import argparse
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

SNAPSHOT = date(2020, 1, 1)
CALENDAR_DAYS = 30

# (id, host_id, neighbourhood, room_type, price, rating)
# Includes the awkward values that real data has: a comma in the price,
# an empty price, an empty rating, and a host with two listings.
LISTINGS = [
    ("1", "101", "Vadhana", "Entire home/apt", "$1,338.49", "4.85"),
    ("2", "101", "Vadhana", "Private room", "$650.00", "5.0"),
    ("3", "102", "Khlong Toei", "Entire home/apt", "$12,000.00", "4.2"),
    ("4", "103", "Phra Nakhon", "Shared room", "$300.00", ""),
    ("5", "104", "Phra Nakhon", "Hotel room", "", "3.9"),
]
REVIEWS_PER_LISTING = {"1": 3, "2": 2, "3": 1, "4": 0, "5": 2}


def make_listings() -> pd.DataFrame:
    rows = []
    for listing_id, host_id, area, room_type, price, rating in LISTINGS:
        n_reviews = REVIEWS_PER_LISTING[listing_id]
        rows.append(
            {
                "id": listing_id,
                "last_scraped": SNAPSHOT.isoformat(),
                "name": f"Sample listing {listing_id}",
                "host_id": host_id,
                "host_since": "2018-05-01",
                "host_response_rate": "95%" if n_reviews else "",
                "host_acceptance_rate": "80%" if n_reviews else "",
                "host_is_superhost": "t" if host_id == "101" else "f",
                "host_listings_count": "2" if host_id == "101" else "1",
                "host_identity_verified": "t",
                "neighbourhood_cleansed": area,
                "latitude": "13.7400",
                "longitude": "100.5600",
                "property_type": "Sample property",
                "room_type": room_type,
                "accommodates": "2",
                "bathrooms": "1.0",
                "bathrooms_text": "1 bath",
                "bedrooms": "1",
                "beds": "1",
                "price": price,
                "minimum_nights": "1",
                "maximum_nights": "365",
                "has_availability": "t",
                "availability_365": "180",
                "number_of_reviews": str(n_reviews),
                "number_of_reviews_ltm": str(n_reviews),
                "first_review": "2019-06-01" if n_reviews else "",
                "last_review": "2019-06-03" if n_reviews else "",
                "review_scores_rating": rating,
                "reviews_per_month": "0.5" if n_reviews else "",
                "estimated_occupancy_l365d": "60",
                "estimated_revenue_l365d": "",
                "instant_bookable": "f",
                "license": "",
                "calculated_host_listings_count": "2" if host_id == "101" else "1",
            }
        )
    return pd.DataFrame(rows)


def make_calendar() -> pd.DataFrame:
    rows = []
    for listing in LISTINGS:
        for day in range(CALENDAR_DAYS):
            rows.append(
                {
                    "listing_id": listing[0],
                    "date": (SNAPSHOT + timedelta(days=day)).isoformat(),
                    "available": "f" if day % 3 == 0 else "t",
                    "minimum_nights": "1",
                    "maximum_nights": "365",
                }
            )
    return pd.DataFrame(rows)


def make_reviews() -> pd.DataFrame:
    rows = []
    for listing_id, how_many in REVIEWS_PER_LISTING.items():
        for n in range(how_many):
            review_id = str(len(rows) + 1)
            rows.append(
                {
                    "listing_id": listing_id,
                    "id": review_id,
                    "date": (date(2019, 6, 1) + timedelta(days=n)).isoformat(),
                    "reviewer_id": str(9000 + len(rows)),
                    "reviewer_name": "Sample",
                    "comments": 'Made-up review, with a comma and "quotes"',
                }
            )
    return pd.DataFrame(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", default="data/ci_sample", help="acts as RAW_DATA_PATH")
    args = parser.parse_args()

    out_dir = Path(args.out) / "bangkok" / SNAPSHOT.isoformat()
    out_dir.mkdir(parents=True, exist_ok=True)

    tables = {
        "listings": make_listings(),
        "calendar": make_calendar(),
        "reviews": make_reviews(),
    }
    for name, df in tables.items():
        df["_snapshot_date"] = SNAPSHOT.isoformat()
        df["_source_url"] = "made-up sample for CI"
        df["_ingested_at"] = "2020-01-01T00:00:00+00:00"
        path = out_dir / f"{name}.parquet"
        df.astype("string").to_parquet(path, index=False)
        print(f"[sample] {path}: {len(df)} rows")


if __name__ == "__main__":
    main()
