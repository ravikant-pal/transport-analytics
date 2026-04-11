import json
import os
import snowflake.connector
from kafka import KafkaConsumer
from dotenv import load_dotenv
from datetime import datetime
from dateutil import parser as dateparser

load_dotenv()

def get_snowflake_conn():
    return snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        schema="RAW"
    )

def insert_batch(cursor, batch: list):
    if not batch:
        return
    cursor.executemany("""
        INSERT INTO ns_departures (
            station, train_category, direction,
            planned_departure, actual_departure,
            delay_seconds, status, cancelled, ingested_at
        ) VALUES (
            %(station)s, %(train_category)s, %(direction)s,
            %(planned_departure)s, %(actual_departure)s,
            %(delay_seconds)s, %(status)s, %(cancelled)s, %(ingested_at)s
        )
    """, batch)
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Inserted {len(batch)} rows into Snowflake")

def clean_timestamp(ts: str) -> str:
    """Convert any timestamp string to Snowflake-friendly format."""
    if not ts:
        return None
    try:
        dt = dateparser.parse(ts)
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    except:
        return None
    
def consume():
    consumer = KafkaConsumer(
        "ns-departures",
        bootstrap_servers="kafka:29092",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id="snowflake-writer"
    )

    conn = get_snowflake_conn()
    cursor = conn.cursor()

    print("Consumer started. Waiting for messages...")

    batch = []
    for message in consumer:
        row = message.value
        row["planned_departure"] = clean_timestamp(row.get("planned_departure"))
        row["actual_departure"] = clean_timestamp(row.get("actual_departure"))
        row["ingested_at"] = clean_timestamp(row.get("ingested_at"))
        batch.append(row)

        if len(batch) >= 50:
            insert_batch(cursor, batch)
            conn.commit()
            batch = []

if __name__ == "__main__":
    consume()