FROM apache/airflow:3.4.1-python3.13

RUN python -m venv /home/airflow/dbt_venv \
 && PIP_USER=false /home/airflow/dbt_venv/bin/pip install --no-cache-dir \
    dbt-core==1.12.8 dbt-bigquery==1.12.5

ENV PATH="${PATH}:/home/airflow/dbt_venv/bin"