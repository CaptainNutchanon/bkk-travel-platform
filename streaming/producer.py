"""Send SIMULATED search and booking events to Kafka.

The events are made up by this script. They are NOT real Airbnb activity.
Only the listing ids and neighbourhood names are real; they are read from
marts.dim_listing and marts.dim_neighbourhood.

Usage:
    python streaming/producer.py --count 1000 --rate 50
"""

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

import psycopg2
from confluent_kafka import Producer
from dotenv import load_dotenv

TOPIC = "simulated_events"
BOOKING_SHARE = 0.1  # assumption: 1 event in 10 is a booking


def load_listings() -> list[tuple[str, str]]:
    """Return (listing_id, neighbourhood) pairs from the warehouse."""
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                select l.listing_id::text, n.neighbourhood_name
                from marts.dim_listing l
                join marts.dim_neighbourhood n using (neighbourhood_key)
                """
            )
            return cur.fetchall()
    finally:
        conn.close()


def make_event(listings: list[tuple[str, str]]) -> dict:
    listing_id, neighbourhood = random.choice(listings)
    is_booking = random.random() < BOOKING_SHARE
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "booking" if is_booking else "search",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "neighbourhood": neighbourhood,
        "listing_id": listing_id if is_booking else None,  # a search has no listing
        "guests": random.randint(1, 6),
        "nights": random.randint(1, 14),
        "is_simulated": True,
    }


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--count", type=int, default=1000, help="number of events")
    parser.add_argument("--rate", type=float, default=50, help="events per second")
    args = parser.parse_args()

    listings = load_listings()
    print(f"[setup] {len(listings):,} real listings loaded, events will be SIMULATED")

    sent = failed = 0

    def on_delivery(err, msg):
        """Kafka's answer for each message: stored, or failed."""
        nonlocal sent, failed
        if err:
            failed += 1
            print(f"[error] {err}")
        else:
            sent += 1

    producer = Producer(
        {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "enable.idempotence": True,  # a network retry does not store a message twice
            "message.timeout.ms": 15000,  # give up on a message after 15 seconds
        }
    )
    try:
        for i in range(1, args.count + 1):
            event = make_event(listings)
            producer.produce(
                TOPIC,
                key=event["neighbourhood"],  # same key -> same partition -> in order
                value=json.dumps(event),
                on_delivery=on_delivery,
            )
            producer.poll(0)  # run on_delivery for answers that have arrived
            if i % 100 == 0:
                print(f"[send] {i:,}/{args.count:,}")
            time.sleep(1 / args.rate)
    except KeyboardInterrupt:
        print("[stop] Ctrl+C")
    finally:
        producer.flush()  # wait until Kafka has answered for every message
    print(f"[done] stored in Kafka: {sent:,}, failed: {failed:,}")
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
