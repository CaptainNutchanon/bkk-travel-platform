"""Count SIMULATED events per minute with Spark Structured Streaming.

Reads the Kafka topic simulated_events, counts events per 1-minute window,
neighbourhood and event type, and keeps the counts up to date in
streaming.simulated_events_per_minute (Postgres).

The events are made up by streaming/producer.py. They are NOT real activity.

Usage:
    python streaming/spark_windows.py                  # runs until Ctrl+C
    python streaming/spark_windows.py --available-now  # read what is there, then stop
"""

import argparse
import os
import time

import psycopg2
import pyspark
from dotenv import load_dotenv
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

TOPIC = "simulated_events"
CHECKPOINT = "data/checkpoints/spark_windows"
KAFKA_CONNECTOR = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"

# The fields of the JSON message that this job needs.
EVENT_SCHEMA = "event_type string, event_time timestamp, neighbourhood string"

CREATE_TABLE = """
create schema if not exists streaming;
create table if not exists streaming.simulated_events_per_minute (
    window_start  timestamptz not null,
    neighbourhood text not null,
    event_type    text not null,
    events        bigint not null,
    updated_at    timestamptz not null default now(),
    primary key (window_start, neighbourhood, event_type)
);
"""

UPSERT = """
insert into streaming.simulated_events_per_minute
    (window_start, neighbourhood, event_type, events)
values %s
on conflict (window_start, neighbourhood, event_type)
do update set events = excluded.events, updated_at = now()
"""


def connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def save_batch(batch: DataFrame, batch_id: int) -> None:
    """Write the counts that changed in this micro-batch to Postgres."""
    rows = [tuple(r) for r in batch.collect()]  # small: one row per changed count
    if not rows:
        return
    conn = connect()
    try:
        with conn, conn.cursor() as cur:  # one transaction
            execute_values(cur, UPSERT, rows, page_size=500)
    finally:
        conn.close()
    print(f"[batch {batch_id}] {len(rows)} counts written")


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--available-now", action="store_true",
                        help="process the messages already in Kafka, then stop")
    args = parser.parse_args()

    conn = connect()
    with conn, conn.cursor() as cur:
        cur.execute(CREATE_TABLE)
    conn.close()

    spark = (
        SparkSession.builder.appName("simulated-events-per-minute")
        .master("local[4]")
        .config("spark.jars.packages", KAFKA_CONNECTOR)
        .config("spark.sql.shuffle.partitions", "4")  # default 200 is for clusters
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")  # only used when there is no checkpoint
        .load()
    )

    events = messages.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")
    ).select("e.*")

    counts = (
        events.withWatermark("event_time", "2 minutes")  # wait 2 minutes for late events
        .groupBy(F.window("event_time", "1 minute"), "neighbourhood", "event_type")
        .count()
        .select(
            # Text with its time zone, so Postgres stores the right moment.
            F.date_format("window.start", "yyyy-MM-dd HH:mm:ssXXX"),
            "neighbourhood", "event_type", "count",
        )
    )

    writer = (
        counts.writeStream.outputMode("update")  # send only the counts that changed
        .foreachBatch(save_batch)
        .option("checkpointLocation", CHECKPOINT)
    )
    if args.available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="5 seconds")

    query = writer.start()
    print(f"[ready] reading '{TOPIC}' (SIMULATED events), stop with Ctrl+C")
    try:
        while query.isActive:  # short sleeps, so Ctrl+C stops the job cleanly
            time.sleep(1)
        query.awaitTermination()  # raises the error if the job failed
        print("[done] all available messages processed")
    except KeyboardInterrupt:
        print("[stop] Ctrl+C")
        query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
