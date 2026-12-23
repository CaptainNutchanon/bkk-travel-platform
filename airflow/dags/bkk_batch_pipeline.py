"""Batch pipeline: Inside Airbnb Bangkok -> Parquet -> Postgres raw -> dbt marts.

One DAG run = one snapshot. The run's date IS the snapshot date, so a backfill
over a date range processes every snapshot published in that range.
"""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, EventsTimetable, Param

# Inside Airbnb publishes on irregular dates, so cron does not fit.
# When a new snapshot appears on insideairbnb.com, add its date here.
SNAPSHOTS = ["2026-09-22"]

PIPELINE = "/opt/pipeline"
VENV = "/home/airflow/pipeline-venv/bin"

# Which snapshot this run processes, e.g. "2026-09-22":
# - scheduled run or backfill: the run's logical date (= a date in SNAPSHOTS)
# - manual "Trigger" button: no logical date, so use the "snapshot" param
SNAPSHOT = "{{ dag_run.logical_date | ds if dag_run.logical_date else params.snapshot }}"

with DAG(
    dag_id="bkk_batch_pipeline",
    schedule=EventsTimetable(
        event_dates=[pendulum.parse(d, tz="UTC") for d in SNAPSHOTS],
    ),
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,  # do not run old snapshots by itself; backfill on purpose
    params={"snapshot": Param(SNAPSHOTS[-1], type="string", pattern=r"^\d{4}-\d{2}-\d{2}$")},
    # Two runs must not rebuild the same tables at once. Backfill ignores this
    # setting, so always add --max-active-runs 1 to "airflow backfill create".
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["bkk-travel"],
) as dag:
    download = BashOperator(
        task_id="download",
        bash_command=f"{VENV}/python {PIPELINE}/ingest/download.py --snapshot {SNAPSHOT}",
    )

    load_raw = BashOperator(
        task_id="load_raw",
        bash_command=f"{VENV}/python {PIPELINE}/ingest/load_raw.py --snapshot {SNAPSHOT}",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"{VENV}/dbt build"
            f" --project-dir {PIPELINE}/dbt --profiles-dir {PIPELINE}/dbt"
        ),
        retries=0,  # a failed data test will fail again; look at it instead
    )

    download >> load_raw >> dbt_build
