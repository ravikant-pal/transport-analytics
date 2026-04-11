import requests
import json
import os

def fetch_rdw(limit: int = 10000) -> list:
    url = "https://opendata.rdw.nl/resource/m9d7-ebf2.json"
    params = {"$limit": limit, "$offset": 0}
    print(f"Fetching {limit} records from RDW...")
    r = requests.get(url, params=params, timeout=30)
    r.raise_for_status()
    records = r.json()
    print(f"Fetched {len(records)} records")
    return records

def save_raw(records: list):
    os.makedirs("/opt/airflow/data", exist_ok=True)
    with open("/tmp/rdw_raw.json", "w") as f:
        json.dump(records, f)
    print(f"Saved to data/rdw_raw.json")

if __name__ == "__main__":
    records = fetch_rdw()
    save_raw(records)