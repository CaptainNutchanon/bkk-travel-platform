"""Download Inside Airbnb CSV files and save them as raw Parquet.

Data: Inside Airbnb (https://insideairbnb.com), licensed CC BY 4.0.

Output layout (one folder per snapshot, so re-runs never mix snapshots):
    {RAW_DATA_PATH}/{city}/{snapshot}/{dataset}.parquet

Raw layer rule: every source column is kept as text (string). Type casting
happens later in dbt staging models, so a bad value never breaks ingestion.

Usage:
    python ingest/download.py --snapshot 2026-09-22
    python ingest/download.py --snapshot 2026-09-22 --datasets listings --force
"""

import argparse
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from dotenv import load_dotenv

BASE_URL = "https://data.insideairbnb.com"
DEFAULT_CITY_PATH = "thailand/central-thailand/bangkok"
DATASETS = ("listings", "calendar", "reviews")
CHUNK_ROWS = 200_000  # read big CSVs in pieces so RAM use stays low


def download_file(url: str, dest: Path) -> None:
    """Stream a file to disk. Writes to a .part file first, then renames."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    with requests.get(url, stream=True, timeout=60) as resp:
        resp.raise_for_status()
        with open(tmp, "wb") as f:
            for block in resp.iter_content(chunk_size=1024 * 1024):
                f.write(block)
    tmp.replace(dest)


def csv_to_parquet(csv_gz: Path, out: Path, snapshot: str, source_url: str) -> int:
    """Convert a gzipped CSV to Parquet chunk by chunk. Returns row count."""
    ingested_at = datetime.now(timezone.utc).isoformat()
    tmp = out.with_suffix(".parquet.part")
    writer = None
    schema = None
    rows = 0
    try:
        reader = pd.read_csv(
            csv_gz,
            dtype=str,
            keep_default_na=False,  # keep empty strings as "" (no guessing)
            chunksize=CHUNK_ROWS,
        )
        for chunk in reader:
            chunk["_snapshot_date"] = snapshot
            chunk["_source_url"] = source_url
            chunk["_ingested_at"] = ingested_at
            if schema is None:
                schema = pa.schema([(c, pa.string()) for c in chunk.columns])
                writer = pq.ParquetWriter(tmp, schema, compression="zstd")
            table = pa.Table.from_pandas(chunk, schema=schema, preserve_index=False)
            writer.write_table(table)
            rows += len(chunk)
    finally:
        if writer is not None:
            writer.close()
    tmp.replace(out)
    return rows


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--snapshot", required=True, help="e.g. 2026-09-22")
    parser.add_argument("--city-path", default=DEFAULT_CITY_PATH)
    parser.add_argument("--datasets", nargs="+", choices=DATASETS, default=list(DATASETS))
    parser.add_argument("--force", action="store_true", help="rebuild even if Parquet exists")
    args = parser.parse_args()

    raw_root = Path(os.getenv("RAW_DATA_PATH", "./data/raw"))
    city = args.city_path.rstrip("/").split("/")[-1]
    out_dir = raw_root / city / args.snapshot
    landing_dir = out_dir / "_landing"

    for name in args.datasets:
        out = out_dir / f"{name}.parquet"
        if out.exists() and not args.force:
            print(f"[skip] {out} already exists (use --force to rebuild)")
            continue
        url = f"{BASE_URL}/{args.city_path}/{args.snapshot}/data/{name}.csv.gz"
        csv_gz = landing_dir / f"{name}.csv.gz"
        if not csv_gz.exists() or args.force:
            print(f"[download] {url}")
            download_file(url, csv_gz)
        print(f"[convert] {csv_gz} -> {out}")
        rows = csv_to_parquet(csv_gz, out, args.snapshot, url)
        print(f"[done] {name}: {rows:,} rows")


if __name__ == "__main__":
    main()
