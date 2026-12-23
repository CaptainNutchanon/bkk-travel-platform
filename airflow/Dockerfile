# Official Airflow image + our pipeline packages in a SEPARATE virtualenv,
# so dbt/pandas versions can never conflict with Airflow's own packages.
FROM apache/airflow:3.4.1
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /home/airflow/pipeline-venv \
    && /home/airflow/pipeline-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
