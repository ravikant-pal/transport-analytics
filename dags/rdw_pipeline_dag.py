from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "ravikant",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="rdw_batch_pipeline",
    default_args=default_args,
    description="Daily RDW vehicle data ingestion and loading to Snowflake",
    schedule_interval="0 2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["batch", "rdw", "snowflake"]
) as dag:

    fetch_rdw = BashOperator(
        task_id="fetch_rdw_data",
        bash_command="pip install requests -q && python -u /opt/airflow/ingestion/rdw_batch.py"
    )

    load_snowflake = BashOperator(
        task_id="load_to_snowflake",
        bash_command="pip install snowflake-connector-python python-dotenv -q && python -u /opt/airflow/processing/rdw_loader.py"
    )

    fetch_rdw >> load_snowflake