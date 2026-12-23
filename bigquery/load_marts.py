"""Copy the dbt marts from Postgres to BigQuery.

For each table: Postgres -> CSV -> Parquet (data/export) -> BigQuery load job.

Made for the BigQuery sandbox (no billing account):
    - the sandbox has no INSERT/UPDATE/DELETE, so each table is replaced as a
      whole by a load job (WRITE_TRUNCATE)
    - storage is 10 GiB for the lifetime of the project and deleting gives
      nothing back, so a table that already has the same row count is skipped
      unless you pass --force
    - tables expire after 60 days; run the script again to bring them back

Login: gcloud auth application-default login. No key file is used.
Settings come from .env: the POSTGRES_* values and GCP_PROJECT_ID.

Usage:
    python bigquery/load_marts.py --dry-run              # only make the Parquet files
    python bigquery/load_marts.py                        # load every table
    python bigquery/load_marts.py --tables dim_date --force
"""

import argparse
import os
from pathlib import Path

import psycopg2
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from dotenv import load_dotenv
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from psycopg2 import sql

SCHEMA = "marts"
DATASET = "bkk_marts"
LOCATION = "asia-southeast1"  # Singapore; cannot be changed after creation
EXPORT_DIR = Path("data/export")

# table -> cluster columns (BigQuery stores rows with similar values together,
# so a filter on these columns reads less data)
TABLES = {
    "dim_date": None,
    "dim_host": None,
    "dim_neighbourhood": None,
    "dim_listing": None,
    "fct_reviews": ["date_key"],
    "fct_listing_availability": ["date_key"],
}

# Postgres type -> Parquet type. A type that is not listed stops the script.
TYPES = {
    "bigint": pa.int64(),
    "integer": pa.int64(),
    "text": pa.string(),
    "boolean": pa.bool_(),
    "date": pa.date32(),
    "numeric": pa.decimal128(38, 9),  # the same as NUMERIC in BigQuery
}


def connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def export_table(cur, table: str) -> tuple[Path, int]:
    """Write one Postgres table to a Parquet file. Return its path and row count."""
    cur.execute(
        "select column_name, data_type from information_schema.columns "
        "where table_schema = %s and table_name = %s order by ordinal_position",
        (SCHEMA, table),
    )
    columns = cur.fetchall()
    if not columns:
        raise RuntimeError(f"{SCHEMA}.{table} not found in Postgres; run dbt build first")
    types = {name: TYPES[data_type] for name, data_type in columns}

    select_list = sql.SQL(", ").join(
        sql.SQL("{0}::numeric(38, 9) as {0}" if data_type == "numeric" else "{0}").format(
            sql.Identifier(name)
        )
        for name, data_type in columns
    )
    copy_sql = sql.SQL(
        "copy (select {} from {}.{}) to stdout with (format csv, header true)"
    ).format(select_list, sql.Identifier(SCHEMA), sql.Identifier(table))

    csv_path = EXPORT_DIR / f"{table}.csv"
    parquet_path = EXPORT_DIR / f"{table}.parquet"
    try:
        with open(csv_path, "wb") as f:
            cur.copy_expert(copy_sql.as_string(cur), f)

        reader = pacsv.open_csv(
            csv_path,
            parse_options=pacsv.ParseOptions(newlines_in_values=True),
            convert_options=pacsv.ConvertOptions(
                column_types=types,
                true_values=["t"],
                false_values=["f"],
                null_values=[""],
                strings_can_be_null=True,
                quoted_strings_can_be_null=False,
            ),
        )
        rows = 0
        with pq.ParquetWriter(parquet_path, reader.schema) as writer:
            for batch in reader:  # one piece at a time, so RAM stays small
                writer.write_batch(batch)
                rows += batch.num_rows
    finally:
        csv_path.unlink(missing_ok=True)

    cur.execute(
        sql.SQL("select count(*) from {}.{}").format(
            sql.Identifier(SCHEMA), sql.Identifier(table)
        )
    )
    in_pg = cur.fetchone()[0]
    if in_pg != rows:
        raise RuntimeError(f"{table}: postgres={in_pg} parquet={rows}")
    return parquet_path, rows


def rows_in_bigquery(client, table_id: str) -> int | None:
    """Row count of a BigQuery table, or None if the table does not exist."""
    try:
        return client.get_table(table_id).num_rows
    except NotFound:
        return None


def load_table(client, path: Path, table_id: str, cluster: list[str] | None):
    """Replace one BigQuery table with a Parquet file. Return the new table."""
    config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        clustering_fields=cluster,
    )
    with open(path, "rb") as f:
        job = client.load_table_from_file(f, table_id, job_config=config)
    job.result()  # wait until the job ends; raises if it failed
    return client.get_table(table_id)


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--tables", nargs="+", choices=list(TABLES), default=list(TABLES))
    parser.add_argument("--dry-run", action="store_true", help="do not touch BigQuery")
    parser.add_argument("--force", action="store_true", help="load even if row counts match")
    args = parser.parse_args()

    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    client = None
    if not args.dry_run:
        client = bigquery.Client(project=os.environ["GCP_PROJECT_ID"], location=LOCATION)
        dataset = bigquery.Dataset(f"{client.project}.{DATASET}")
        dataset.location = LOCATION
        client.create_dataset(dataset, exists_ok=True)

    conn = connect()
    # one read-only view of the database, so all tables match each other
    conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
    try:
        with conn, conn.cursor() as cur:
            for table in args.tables:
                path, rows = export_table(cur, table)
                size_mb = path.stat().st_size / 1e6
                print(f"[export] {table}: {rows:,} rows, {size_mb:.1f} MB Parquet")
                if client is None:
                    continue

                table_id = f"{client.project}.{DATASET}.{table}"
                if not args.force and rows_in_bigquery(client, table_id) == rows:
                    print(f"[skip]   {table}: BigQuery already has {rows:,} rows")
                    continue

                loaded = load_table(client, path, table_id, TABLES[table])
                if loaded.num_rows != rows:
                    raise RuntimeError(f"{table}: parquet={rows} bigquery={loaded.num_rows}")
                print(
                    f"[load]   {table}: {loaded.num_rows:,} rows, "
                    f"{loaded.num_bytes / 1e6:.1f} MB in BigQuery"
                )
    finally:
        conn.close()


if __name__ == "__main__":
    main()
