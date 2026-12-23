"""Compare pandas and PySpark on the same calendar Parquet file.

Both engines answer the same three questions, and the script stops if their
answers differ. Every timing includes reading the Parquet file.

Each engine runs in its own process, so memory numbers do not mix.

Usage:
    python benchmark/pandas_vs_spark.py --snapshot 2026-09-22
"""

import argparse
import json
import os
import platform
import resource
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

RESULT_FILE = Path(__file__).parent / "results.md"
QUESTIONS = {
    "by_month": "Availability rate per month",
    "by_listing": "Open nights per listing",
    "by_neighbourhood": "Join listings, rate per neighbourhood",
}


# ---------- pandas ----------
def pandas_questions(calendar: str, listings: str) -> dict:
    def by_month():
        df = pd.read_parquet(calendar, columns=["date", "available"])
        df["month"] = df["date"].str[:7]
        df["open"] = (df["available"] == "t").astype(int)
        return df.groupby("month", as_index=False).agg(
            nights=("open", "size"), open_nights=("open", "sum")
        )

    def by_listing():
        df = pd.read_parquet(calendar, columns=["listing_id", "available"])
        df["open"] = (df["available"] == "t").astype(int)
        return df.groupby("listing_id", as_index=False).agg(
            nights=("open", "size"), open_nights=("open", "sum")
        )

    def by_neighbourhood():
        cal = pd.read_parquet(calendar, columns=["listing_id", "available"])
        lst = pd.read_parquet(listings, columns=["id", "neighbourhood_cleansed"])
        cal["open"] = (cal["available"] == "t").astype(int)
        df = cal.merge(lst, left_on="listing_id", right_on="id", how="inner")
        return df.groupby("neighbourhood_cleansed", as_index=False).agg(
            nights=("open", "size"), open_nights=("open", "sum")
        )

    return {"by_month": by_month, "by_listing": by_listing, "by_neighbourhood": by_neighbourhood}


# ---------- PySpark ----------
def spark_questions(spark, calendar: str, listings: str) -> dict:
    from pyspark.sql import functions as F

    is_open = (F.col("available") == "t").cast("int")
    totals = [F.count("*").alias("nights"), F.sum(is_open).alias("open_nights")]

    def by_month():
        df = spark.read.parquet(calendar)
        month = F.substring("date", 1, 7).alias("month")
        return df.groupBy(month).agg(*totals).toArrow().to_pandas()

    def by_listing():
        df = spark.read.parquet(calendar)
        return df.groupBy("listing_id").agg(*totals).toArrow().to_pandas()

    def by_neighbourhood():
        cal = spark.read.parquet(calendar)
        lst = spark.read.parquet(listings).select("id", "neighbourhood_cleansed")
        df = cal.join(lst, cal["listing_id"] == lst["id"], "inner")
        return df.groupBy("neighbourhood_cleansed").agg(*totals).toArrow().to_pandas()

    return {"by_month": by_month, "by_listing": by_listing, "by_neighbourhood": by_neighbourhood}


# ---------- measuring ----------
def peak_memory_mb(spark=None) -> float:
    """Highest RAM use so far. For Spark, add the Java process."""
    peak_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if spark is not None:
        java_pid = spark._jvm.java.lang.ProcessHandle.current().pid()
        for line in Path(f"/proc/{java_pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                peak_kb += int(line.split()[1])
    return peak_kb / 1024


def run_engine(engine: str, calendar: str, listings: str, repeats: int, out_dir: Path) -> None:
    """Child process: time every question and save timings + answers."""
    spark = None
    startup = 0.0
    if engine == "spark":
        start = time.perf_counter()
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.master("local[*]")
            .appName("bkk-benchmark")
            .config("spark.driver.memory", "4g")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.sql.shuffle.partitions", os.cpu_count())
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        startup = time.perf_counter() - start
        questions = spark_questions(spark, calendar, listings)
    else:
        questions = pandas_questions(calendar, listings)

    seconds = {}
    for name, ask in questions.items():
        seconds[name] = []
        for i in range(repeats):
            start = time.perf_counter()
            answer = ask()
            seconds[name].append(time.perf_counter() - start)
            print(f"[{engine}] {name} run {i + 1}: {seconds[name][-1]:.2f}s", flush=True)
        key = answer.columns[0]
        answer = answer.sort_values(key).reset_index(drop=True)
        answer.to_csv(out_dir / f"{engine}_{name}.csv", index=False)

    stats = {"startup": startup, "seconds": seconds, "peak_mb": peak_memory_mb(spark)}
    if spark is not None:  # how many pieces Spark splits the file into
        stats["partitions"] = spark.read.parquet(calendar).rdd.getNumPartitions()
    (out_dir / f"{engine}.json").write_text(json.dumps(stats))
    if spark is not None:
        spark.stop()


def check_same_answers(out_dir: Path) -> None:
    for name in QUESTIONS:
        a = pd.read_csv(out_dir / f"pandas_{name}.csv", dtype=str)
        b = pd.read_csv(out_dir / f"spark_{name}.csv", dtype=str)
        if not a.equals(b):
            raise RuntimeError(f"pandas and Spark disagree on {name}")
        print(f"[check] {name}: same answer ({len(a):,} rows)")


def make_report(stats: dict, rows: int, size_mb: float, snapshot: str, repeats: int) -> str:
    from importlib.metadata import version

    p, s = stats["pandas"], stats["spark"]
    ram_gb = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1024**3
    lines = [
        "# pandas vs PySpark",
        "",
        f"Calendar snapshot {snapshot}: {rows:,} rows, {size_mb:.0f} MB Parquet. "
        f"Median of {repeats} runs, reading the file included.",
        "",
        "| Question | pandas (s) | PySpark (s) | PySpark first run (s) |",
        "|---|---|---|---|",
    ]
    for name, label in QUESTIONS.items():
        ps, ss = p["seconds"][name], s["seconds"][name]
        lines.append(
            f"| {label} | {statistics.median(ps):.2f} | {statistics.median(ss):.2f} | {ss[0]:.2f} |"
        )
    lines += [
        f"| Engine startup | - | {s['startup']:.2f} | - |",
        f"| Peak RAM (MB) | {p['peak_mb']:,.0f} | {s['peak_mb']:,.0f} | - |",
        "",
        f"Machine: {os.cpu_count()} CPU threads, {ram_gb:.1f} GB RAM visible to Linux. "
        f"Python {platform.python_version()}, pandas {version('pandas')}, "
        f"PySpark {version('pyspark')} in local mode (one machine, not a cluster). "
        f"Spark read the calendar file in {s['partitions']} partition(s).",
        "",
    ]
    return "\n".join(lines)


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--snapshot", required=True, help="e.g. 2026-09-22")
    parser.add_argument("--city", default="bangkok")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--engine", choices=("pandas", "spark"), help=argparse.SUPPRESS)
    parser.add_argument("--out-dir", help=argparse.SUPPRESS)
    args = parser.parse_args()

    folder = Path(os.getenv("RAW_DATA_PATH", "./data/raw")) / args.city / args.snapshot
    calendar, listings = folder / "calendar.parquet", folder / "listings.parquet"
    for path in (calendar, listings):
        if not path.exists():
            raise FileNotFoundError(f"{path} not found; run ingest/download.py first")

    if args.engine:  # we are the child process
        run_engine(args.engine, str(calendar), str(listings), args.repeats, Path(args.out_dir))
        return

    import pyarrow.parquet as pq

    with tempfile.TemporaryDirectory() as tmp:
        stats = {}
        for engine in ("pandas", "spark"):
            subprocess.run(
                [sys.executable, __file__, "--snapshot", args.snapshot, "--city", args.city,
                 "--repeats", str(args.repeats), "--engine", engine, "--out-dir", tmp],
                check=True,
            )
            stats[engine] = json.loads((Path(tmp) / f"{engine}.json").read_text())
        check_same_answers(Path(tmp))

    rows = pq.ParquetFile(calendar).metadata.num_rows
    size_mb = calendar.stat().st_size / 1024**2
    report = make_report(stats, rows, size_mb, args.snapshot, args.repeats)
    RESULT_FILE.write_text(report)
    print("\n" + report)
    print(f"[saved] {RESULT_FILE}")


if __name__ == "__main__":
    main()
