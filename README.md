# Bangkok Travel Data Platform

An ELT pipeline for Bangkok short-term rental data, built as a learning and
portfolio project. It downloads Inside Airbnb data, stores it as Parquet, loads
it into PostgreSQL and models it into a star schema with dbt. Airflow runs that
batch flow in Docker. The finished star schema is copied to BigQuery, and a
small Kafka pipeline handles **simulated** events.

```mermaid
flowchart LR
    A[Inside Airbnb<br/>CSV.gz] -->|download.py| B[Parquet<br/>data/raw]
    B -->|load_raw.py<br/>COPY, one transaction| C[(Postgres<br/>raw)]
    C -->|dbt| D[(staging<br/>views)]
    D -->|dbt| E[(marts<br/>star schema)]
    F[Airflow DAG] -.runs.-> A
    E -->|real listing ids| P[producer.py<br/>SIMULATED events]
    P --> K[Kafka topic<br/>3 partitions]
    K -->|consumer.py| C
    E -->|load_marts.py<br/>Parquet load jobs| G[(BigQuery<br/>sandbox)]
```

## What it does

| Layer | Tool | Details |
|---|---|---|
| Ingest | Python, pandas, pyarrow | Streams CSV.gz in 200k-row chunks to Parquet. All columns kept as text. |
| Load | psycopg2 `COPY` | Delete + insert of one snapshot in a single transaction, with a row-count check. |
| Transform | dbt-core 1.12 + dbt-postgres | `raw` → `staging` (typed views) → `marts` (star schema tables). |
| Test | dbt tests | 41 tests on 9 models: unique, not_null, accepted_values, relationships, 2 custom SQL tests. |
| Orchestrate | Airflow 3.4 (Docker) | `download >> load_raw >> dbt_build`, retries, backfill by snapshot date. |
| Cloud | BigQuery sandbox | The 6 marts tables, 12.05 million rows, replaced by Parquet load jobs. |
| Stream | Kafka 4.4 (Docker) | Simulated events, at-least-once delivery, no duplicate rows. |

Data size (snapshot 2026-09-22): listings 30,922 rows, calendar 11,286,530 rows,
reviews 721,646 rows. A full DAG run takes about 1 minute on a laptop
(dbt build is the slowest task, about 40 s).

## Repository layout

| Folder | Content |
|---|---|
| `ingest/` | Download the source files and load them into Postgres |
| `dbt/` | Staging and marts models, tests |
| `airflow/` | Docker image and DAG |
| `bigquery/` | Copy the marts to BigQuery |
| `streaming/` | Kafka producer and consumer (simulated events) |
| `benchmark/` | pandas vs PySpark |

## Star schema

- `fct_listing_availability`: one row per listing per calendar date
- `fct_reviews`: one row per guest review
- `dim_listing`, `dim_host`, `dim_neighbourhood`, `dim_date`

## Design decisions

- **Idempotent loads.** Each run deletes the rows of its snapshot and inserts
  them again inside one transaction. Running it twice gives the same data, and
  a failure halfway rolls back to the previous state.
- **Raw stays raw.** Every source column is stored as text. Casting happens in
  dbt staging, so a bad value never breaks ingestion.
- **One DAG run = one snapshot.** Inside Airbnb publishes on irregular dates,
  so the DAG uses an `EventsTimetable` with the snapshot dates instead of cron.
  `airflow backfill create` replays every snapshot in a date range.
- **Fail fast.** If a task fails, later tasks do not run, so the marts keep the
  last good data instead of being rebuilt from incomplete input.
- **Separate virtualenv in the Airflow image** so dbt and pandas versions never
  conflict with Airflow's own dependencies.

## Run it locally

Requirements: Docker with Compose, Python 3.14 (only for running scripts by hand).

```bash
cp .env.example .env              # fill in a password; change POSTGRES_PORT if 5432 is taken
make up                           # Postgres on 127.0.0.1:${POSTGRES_PORT}
make airflow-build                # build the Airflow image (first time only)
make airflow-up                   # Airflow UI on http://localhost:8080 (local only, no login)

docker exec bkk_airflow airflow dags unpause bkk_batch_pipeline
docker exec bkk_airflow airflow dags trigger bkk_batch_pipeline

# replay every snapshot in a range, one run at a time
docker exec bkk_airflow airflow backfill create --dag-id bkk_batch_pipeline \
  --from-date 2026-01-01 --to-date 2026-12-31 --max-active-runs 1
```

`.env` and `data/` are git-ignored. The Airflow setup uses `airflow standalone`
and has authentication turned off, which is for local development only.

## Benchmark: pandas vs PySpark

Same three questions on the real calendar data (11,286,530 rows, 3 MB as
Parquet). Median of 5 runs, reading the file included. The script checks that
both engines return the same answers.

| Question | pandas | PySpark (local mode) |
|---|---|---|
| Availability rate per month | 0.33 s | 1.03 s |
| Open nights per listing | 0.24 s | 0.79 s |
| Join listings, rate per neighbourhood | 0.96 s | 1.08 s |
| Engine startup | - | 3.20 s |
| Peak RAM | 2,924 MB | 1,225 MB |

- pandas was faster on every question: the data still fits in the RAM of one
  machine, while Spark has extra startup and planning costs.
- PySpark used about 42% of the RAM that pandas used.
- The file is so small that Spark read it as 1 partition, so the read step used
  1 of 28 CPU threads.
- Limits: one dataset on one laptop, not a cluster. The data size at which
  Spark becomes faster was not measured.

Run it (needs Java 17, 21 or 25):

    pip install -r requirements-benchmark.txt
    python benchmark/pandas_vs_spark.py --snapshot 2026-09-22

Full output: [benchmark/results.md](benchmark/results.md)

## Streaming with Kafka (simulated events)

**The search and booking events are simulated.** `streaming/producer.py` makes
them up at random; they are not real Airbnb activity and say nothing about real
demand. Only the listing ids and neighbourhood names come from the warehouse.

- Kafka 4.4.0 runs as a single node in Docker.
- The topic `simulated_events` has 3 partitions. The key is the neighbourhood,
  so events of one neighbourhood stay in order. The cost is uneven partitions.
- `streaming/consumer.py` writes to `raw.simulated_events`. It commits to
  Postgres first and the Kafka offset second (at-least-once). `event_id` is the
  primary key with `ON CONFLICT DO NOTHING`, so repeated messages add no rows.

What was tested on one laptop:

| Test | Result |
|---|---|
| Send 1,000 events | 1,000 rows in Postgres, lag 0 |
| Send 300 more while the consumer is off | lag 300, all 300 read after restart |
| Reset the offsets and read all 1,300 again | 0 new rows, still 1,300 unique events |

Run it (Postgres must be up and the dbt marts built):

    pip install -r requirements-streaming.txt
    docker compose -f docker-compose.kafka.yml up -d
    docker exec bkk_kafka /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server localhost:9092 --create --topic simulated_events \
      --partitions 3 --replication-factor 1
    python streaming/producer.py --count 1000 --rate 50
    python streaming/consumer.py    # stop with Ctrl+C

Limits: one broker, no password, throughput was not measured, and the events
are not modelled in dbt or run by Airflow yet.

## BigQuery

`bigquery/load_marts.py` copies the 6 marts tables from Postgres to BigQuery:
Postgres `COPY` to Parquet, then one load job per table.

Result with the snapshot 2026-09-22:

| | |
|---|---|
| Rows loaded | 12,053,175, the same as Postgres in every table |
| Parquet sent | 27 MB |
| Size in BigQuery (before compression) | 1,006 MB |

The same query (top 5 neighbourhoods by share of open nights) returned the same
numbers in Postgres and in BigQuery. It read 377 MB, because BigQuery reads only
the columns a query uses.

The project uses the free [sandbox](https://docs.cloud.google.com/bigquery/docs/sandbox)
without a billing account, and that shaped the design:

- **No `INSERT`, `UPDATE` or `DELETE`**, so each load replaces the whole table
  (`WRITE_TRUNCATE`). Running it again never creates duplicates.
- **10 GiB of storage for the lifetime of the project**, so a table is skipped
  when the row count already matches. If values change but the count does not,
  use `--force`.
- **Tables and partitions expire after 60 days**, so the fact tables are
  clustered by `date_key`, not partitioned by date. Run the script again to
  bring expired tables back.
- **No key files.** Login uses Application Default Credentials.

Run it (needs the gcloud CLI, your own project, and the dbt marts built):

    gcloud auth application-default login
    gcloud auth application-default set-quota-project YOUR_PROJECT_ID
    # put GCP_PROJECT_ID=YOUR_PROJECT_ID in .env
    pip install -r requirements-bigquery.txt
    python bigquery/load_marts.py --dry-run    # only make the Parquet files
    python bigquery/load_marts.py

## Known limitations

- Only one snapshot (2026-09-22) is loaded so far. Staging reads the latest
  snapshot, so the marts always show the newest data.
- Inside Airbnb's "unavailable" calendar days are not the same as bookings:
  a host can block dates. The marts describe availability, not occupancy.
- `price` is the listed nightly price at scrape time; the currency looks like
  THB but this is not verified.
- The BigQuery load is run by hand, not by Airflow, and the effect of
  clustering was not measured.
- Surrogate keys use `md5()` text; integer keys would be smaller.

## Roadmap (not done yet)

- Spark Structured Streaming on the simulated events
- GitHub Actions CI, dashboard (Metabase)
- Cloud Storage as a raw layer, and dbt running directly on BigQuery

## Data source and license

Data from [Inside Airbnb](https://insideairbnb.com/get-the-data/), licensed
under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). This project
is not affiliated with Airbnb or Inside Airbnb. Raw data is not stored in this
repository; `ingest/download.py` fetches it.
