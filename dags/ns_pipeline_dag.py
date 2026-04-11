
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import snowflake.connector
from dotenv import load_dotenv
import os

load_dotenv("/opt/airflow/.env")

default_args = {
    "owner": "ravikant",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

def check_data_freshness(**context):
    conn = snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE")
    )
    cursor = conn.cursor()
    cursor.execute("""
        SELECT COUNT(*) FROM transport_analytics.raw.ns_departures
        WHERE load_timestamp >= DATEADD('hour', -1, CURRENT_TIMESTAMP())
    """)
    count = cursor.fetchone()[0]
    conn.close()

    print(f"Rows loaded in last hour: {count}")
    if count == 0:
        raise ValueError("No new NS rows in last hour — pipeline may be stale!")
    print("Freshness check passed!")

def build_delay_summary(**context):
    conn = snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE")
    )
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO transport_analytics.processed.delay_summary
        SELECT
            station,
            DATE(planned_departure)     AS date,
            train_category,
            AVG(delay_seconds)          AS avg_delay_seconds,
            MAX(delay_seconds)          AS max_delay_seconds,
            COUNT(*)                    AS total_departures,
            ROUND(
                SUM(CASE WHEN delay_seconds < 180 THEN 1 ELSE 0 END) * 100.0
                / COUNT(*), 2
            )                           AS on_time_pct,
            CURRENT_TIMESTAMP()         AS processed_at
        FROM transport_analytics.raw.ns_departures
        WHERE DATE(planned_departure) = CURRENT_DATE()
        GROUP BY 1, 2, 3
    """)
    conn.close()
    print("Delay summary built successfully!")

with DAG(
    dag_id="ns_streaming_monitor",
    default_args=default_args,
    description="Hourly NS pipeline health check and delay aggregation",
    schedule_interval="0 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["streaming", "ns", "snowflake"]
) as dag:

    freshness_check = PythonOperator(
        task_id="check_data_freshness",
        python_callable=check_data_freshness
    )

    aggregate = PythonOperator(
        task_id="build_delay_summary",
        python_callable=build_delay_summary
    )

    freshness_check >> aggregate