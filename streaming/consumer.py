"""Read SIMULATED events from Kafka and write them to raw.simulated_events.

Order of work for each batch:
    1. read messages from Kafka
    2. insert them into Postgres and commit
    3. only then tell Kafka "I am done up to here" (commit the offset)

If the script dies between 2 and 3, Kafka sends the same messages again.
event_id is the primary key, so the repeated rows are ignored.

Usage:
    python streaming/consumer.py        # stop with Ctrl+C
"""

import json
import os

import psycopg2
from confluent_kafka import Consumer, KafkaException
from dotenv import load_dotenv
from psycopg2.extras import execute_values

TOPIC = "simulated_events"
GROUP_ID = "postgres-writer"
BATCH_SIZE = 500

CREATE_TABLE = """
create schema if not exists raw;
create table if not exists raw.simulated_events (
    event_id        text primary key,
    event_type      text not null,
    event_time      timestamptz not null,
    neighbourhood   text not null,
    listing_id      text,
    guests          integer,
    nights          integer,
    is_simulated    boolean not null,
    kafka_partition integer not null,
    kafka_offset    bigint not null,
    loaded_at       timestamptz not null default now()
);
"""

INSERT = """
insert into raw.simulated_events (
    event_id, event_type, event_time, neighbourhood, listing_id,
    guests, nights, is_simulated, kafka_partition, kafka_offset
) values %s
on conflict (event_id) do nothing
returning event_id
"""


def connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def to_row(msg) -> tuple:
    """Turn one Kafka message (JSON bytes) into one table row."""
    e = json.loads(msg.value())
    return (
        e["event_id"], e["event_type"], e["event_time"], e["neighbourhood"],
        e["listing_id"], e["guests"], e["nights"], e["is_simulated"],
        msg.partition(), msg.offset(),
    )


def save(conn, rows: list[tuple]) -> int:
    """Insert rows in one transaction. Return how many were new."""
    with conn, conn.cursor() as cur:
        return len(execute_values(cur, INSERT, rows, page_size=BATCH_SIZE, fetch=True))


def main() -> None:
    load_dotenv()
    conn = connect()
    with conn, conn.cursor() as cur:
        cur.execute(CREATE_TABLE)

    consumer = Consumer(
        {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",  # a new group starts at the first message
            "enable.auto.commit": False,  # we commit ourselves, after Postgres
        }
    )
    consumer.subscribe([TOPIC])
    print(f"[ready] waiting for messages in '{TOPIC}', stop with Ctrl+C")

    total = 0
    try:
        while True:
            # wait up to 1 second, return at most BATCH_SIZE messages
            messages = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)
            if not messages:
                continue
            for msg in messages:
                if msg.error():
                    raise KafkaException(msg.error())

            new = save(conn, [to_row(m) for m in messages])  # Postgres first
            consumer.commit(asynchronous=False)  # Kafka offset second
            total += new
            print(f"[batch] read {len(messages)}, new {new}, total new {total:,}")
    except KeyboardInterrupt:
        print(f"[stop] Ctrl+C, new rows this run: {total:,}")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
