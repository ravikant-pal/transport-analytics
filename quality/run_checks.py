import snowflake.connector
import pandas as pd
from dotenv import load_dotenv
import os

load_dotenv()

def get_data() -> pd.DataFrame:
    conn = snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE")
    )
    df = pd.read_sql("""
        SELECT * FROM transport_analytics.raw.ns_departures
        ORDER BY load_timestamp DESC
        LIMIT 5000
    """, conn)
    conn.close()
    df.columns = df.columns.str.lower()  # ADD THIS LINE
    return df

def run_checks(df: pd.DataFrame):
    print(f"Running quality checks on {len(df)} rows...")
    failures = []

    # Check 1 — no null stations
    null_stations = df["station"].isnull().sum()
    if null_stations > 0:
        failures.append(f"❌ {null_stations} rows have null station")
    else:
        print("✅ No null stations")

    # Check 2 — valid station codes only
    valid_stations = {"ASD", "RTD", "UT", "EHV"}
    invalid = df[~df["station"].isin(valid_stations)]
    if len(invalid) > 0:
        failures.append(f"❌ {len(invalid)} rows have invalid station codes")
    else:
        print("✅ All station codes valid")

    # Check 3 — no negative delays
    negative = df[df["delay_seconds"] < 0]
    if len(negative) > 0:
        failures.append(f"❌ {len(negative)} rows have negative delay")
    else:
        print("✅ No negative delays")

    # Check 4 — delay sanity (max 2 hours)
    absurd = df[df["delay_seconds"] > 7200]
    if len(absurd) > 0:
        failures.append(f"❌ {len(absurd)} rows have delay > 2 hours")
    else:
        print("✅ All delays within sane range")

    # Check 5 — no null planned departures
    null_dt = df["planned_departure"].isnull().sum()
    if null_dt > 0:
        failures.append(f"❌ {null_dt} rows have null planned_departure")
    else:
        print("✅ No null planned departures")

    # Check 6 — freshness (latest row within last 2 hours)
    latest = pd.to_datetime(df["load_timestamp"]).max()
    now = pd.Timestamp.now("UTC").tz_localize(None)
    latest_naive = latest.tz_localize(None) if latest.tzinfo else latest
    age_minutes = (now - latest_naive).total_seconds() / 60
    if age_minutes > 120:
        failures.append(f"❌ Data is stale — latest row is {age_minutes:.0f} minutes old")
    else:
        print(f"✅ Data is fresh — latest row is {age_minutes:.0f} minutes old")

    # Summary
    print("\n--- Quality Check Summary ---")
    if failures:
        for f in failures:
            print(f)
        raise ValueError(f"{len(failures)} quality checks failed!")
    else:
        print("✅ All quality checks passed!")

if __name__ == "__main__":
    df = get_data()
    run_checks(df)