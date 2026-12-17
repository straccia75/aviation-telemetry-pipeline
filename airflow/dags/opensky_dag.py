from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

PROJECT_DIR = "/opt/airflow/project"


@dag(
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Rome"),
    # No need to execute past days since the system will process only closed days and idempotency will
    # identify which files are ready to be uploaded and which ones dont need to be uploaded.
    catchup=False,
    #How many DAG instances can run at simultaneously
    max_active_runs=1,
    #Default arguments for the DAG with 5 minutes between retries after failure
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
)

def open_sky_orchestration():
    #Executes task to upload the bronze layer to the GCS for only closed days
    upload_bronze = BashOperator(
        task_id="upload_bronze",
        #Executes terminal commands
        bash_command="python gcp_loader.py",
        cwd=f"{PROJECT_DIR}/cloud",
    )
    #Executes dbt validations and transformations
    build_models = BashOperator(
        task_id="build_models",
        #Executes terminal commands
        bash_command="dbt build",
        cwd=f"{PROJECT_DIR}/dbt",
    )
    #If upload fails, dbt should not be run so it has 
    #to depend completely on previous task successful completion
    upload_bronze >> build_models

open_sky_orchestration()