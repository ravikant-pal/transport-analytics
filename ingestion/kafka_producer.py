import json
import time
import requests
from datetime import datetime, timezone
from dateutil import parser as dateparser

NS_KEY ='d7969a32c74a48c6bba1df17a8a28fd4'  # same key you used in the test

STATIONS = ["ASD", "RTD", "UT", "EHV"]

def fetch_departures(station: str) -> list:
    headers = {"Ocp-Apim-Subscription-Key": NS_KEY}
    r = requests.get(
        "https://gateway.apiportal.ns.nl/reisinformatie-api/api/v2/departures",
        params={"station": station},
        headers=headers,
        timeout=10
    )
    r.raise_for_status()
    return r.json().get("payload", {}).get("departures", [])

def calculate_delay(planned: str, actual: str) -> int:
    """Calculate delay in seconds from two datetime strings."""
    try:
        planned_dt = dateparser.parse(planned)
        actual_dt = dateparser.parse(actual)
        diff = (actual_dt - planned_dt).total_seconds()
        return max(0, int(diff))  # no negative delays
    except:
        return 0

def build_event(station: str, dep: dict) -> dict:
    planned = dep.get("plannedDateTime", "")
    actual = dep.get("actualDateTime", "")
    
    # Use delayInSeconds if present, otherwise calculate it
    delay = dep.get("delayInSeconds")
    if delay is None:
        delay = calculate_delay(planned, actual)

    return {
        "station": station,
        "train_category": dep.get("trainCategory"),
        "direction": dep.get("direction"),
        "planned_departure": planned,
        "actual_departure": actual,
        "delay_seconds": delay,
        "status": dep.get("departureStatus"),
        "cancelled": dep.get("cancelled", False),
        "ingested_at": datetime.now(timezone.utc).isoformat()
    }

def produce_events():
    from kafka import KafkaProducer
    
    producer = KafkaProducer(
        bootstrap_servers="kafka:29092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    while True:
        for station in STATIONS:
            try:
                departures = fetch_departures(station)
                for dep in departures:
                    event = build_event(station, dep)
                    producer.send("ns-departures", value=event)
                producer.flush()
                print(f"[{datetime.now().strftime('%H:%M:%S')}] Sent {len(departures)} events for {station}")
            except Exception as e:
                print(f"Error for {station}: {e}")

        print("--- Sleeping 60 seconds ---")
        time.sleep(60)

if __name__ == "__main__":
    produce_events()