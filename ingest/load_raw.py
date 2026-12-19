"""Load raw Parquet files into the Postgres `raw` schema.

Reads {RAW_DATA_PATH}/{city}/{snapshot}/{dataset}.parquet and loads each file
into raw.{dataset}. All columns are text, the same as the Parquet files.

Idempotent: for each table, rows of this snapshot are deleted and re-inserted
inside one transaction, so running it twice gives the same result, and a
failure halfway leaves the table as it was.

Connection settings come from .env (POSTGRES_USER, POSTGRES_PASSWORD,
POSTGRES_DB, POSTGRES_PORT, optional POSTGRES_HOST). Never hard-code them.

Usage:
    python ingest/load_raw.py --snapshot 2026-09-22
    python ingest/load_raw.py --snapshot 2026-09-22 --datasets listings
"""

import argparse
import io
import os
from pathlib import Path

import psycopg2
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from dotenv import load_dotenv
from psycopg2 import sql

DATASETS = ("listings", "calendar", "reviews")
BATCH_ROWS = 200_000
SCHEMA = "raw"


def connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def ensure_table(cur, table: str, columns: list[str]) -> None:
    """Create the table if missing; add any new text columns (schema drift)."""
    cols_sql = sql.SQL(", ").join(
        sql.SQL("{} text").format(sql.Identifier(c)) for c in columns
    )
    cur.execute(
        sql.SQL("CREATE TABLE IF NOT EXISTS {}.{} ({})").format(
            sql.Identifier(SCHEMA), sql.Identifier(table), cols_sql
        )
    )
    for c in columns:
        cur.execute(
            sql.SQL("ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS {} text").format(
                sql.Identifier(SCHEMA), sql.Identifier(table), sql.Identifier(c)
            )
        )


def load_one(conn, parquet_path: Path, table: str, snapshot: str) -> int:
    pf = pq.ParquetFile(parquet_path)
    columns = pf.schema_arrow.names
    copy_sql = sql.SQL(
        "COPY {}.{} ({}) FROM STDIN WITH (FORMAT csv, HEADER true)"
    ).format(
        sql.Identifier(SCHEMA),
        sql.Identifier(table),
        sql.SQL(", ").join(sql.Identifier(c) for c in columns),
    )
    rows = 0
    with conn:  # one transaction: commit on success, rollback on error
        with conn.cursor() as cur:
            ensure_table(cur, table, columns)
            cur.execute(
                sql.SQL("DELETE FROM {}.{} WHERE _snapshot_date = %s").format(
                    sql.Identifier(SCHEMA), sql.Identifier(table)
                ),
                (snapshot,),
            )
            print(f"[delete] {SCHEMA}.{table} snapshot={snapshot}: {cur.rowcount:,} old rows")
            for batch in pf.iter_batches(batch_size=BATCH_ROWS):
                buf = io.BytesIO()
                pacsv.write_csv(batch, buf)
                buf.seek(0)
                cur.copy_expert(copy_sql.as_string(cur), buf)
                rows += batch.num_rows
            cur.execute(
                sql.SQL("SELECT count(*) FROM {}.{} WHERE _snapshot_date = %s").format(
                    sql.Identifier(SCHEMA), sql.Identifier(table)
                ),
                (snapshot,),
            )
            in_db = cur.fetchone()[0]
            if in_db != rows:
                raise RuntimeError(f"row count mismatch: parquet={rows} db={in_db}")
    return rows


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--snapshot", required=True, help="e.g. 2026-09-22")
    parser.add_argument("--city", default="bangkok")
    parser.add_argument("--datasets", nargs="+", choices=DATASETS, default=list(DATASETS))
    args = parser.parse_args()

    raw_root = Path(os.getenv("RAW_DATA_PATH", "./data/raw"))
    snap_dir = raw_root / args.city / args.snapshot

    conn = connect()
    try:
        for name in args.datasets:
            path = snap_dir / f"{name}.parquet"
            if not path.exists():
                raise FileNotFoundError(f"{path} not found; run ingest/download.py first")
            print(f"[load] {path} -> {SCHEMA}.{name}")
            rows = load_one(conn, path, name, args.snapshot)
            print(f"[done] {SCHEMA}.{name}: {rows:,} rows")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
