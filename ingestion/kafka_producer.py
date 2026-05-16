import json
import time
import os
import requests
from datetime import datetime, timezone
from dateutil import parser as dateparser
from concurrent.futures import ThreadPoolExecutor, as_completed

# Load API key from environment (fallback to hardcoded for development)
NS_KEY = os.getenv('NS_API_KEY', 'd7969a32c74a48c6bba1df17a8a28fd4')

# Extended station list - 12 stations for comprehensive coverage
STATIONS = [
    "ASD",    # Amsterdam Centraal
    "RTD",    # Rotterdam Centraal
    "UT",     # Utrecht Centraal
    "EHV",    # Eindhoven Centraal
    "DH",     # Den Haag Centraal
    "ASDM",   # Amsterdam Muiderpoort
    "ASDZ",   # Amsterdam Sloterdijk
    "GSB",    # Gouda
    "HL",     # Hilversum
    "ALM",    # Almere Centrum
    "ZWN",    # Zaandam
    "SCH",    # Schiphol Airport
]

# Kafka configuration - use localhost for host machine access
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
KAFKA_TOPIC = 'ns-departures'

# Polling interval (seconds) - NS API updates every ~30 seconds
POLL_INTERVAL = int(os.getenv('POLL_INTERVAL', '60'))
BATCH_SIZE = 50  # Process in batches to avoid overwhelming the API


def fetch_departures(station: str, max_retries: int = 3) -> list:
    """Fetch departures from NS API with retry logic."""
    headers = {"Ocp-Apim-Subscription-Key": NS_KEY}
    url = "https://gateway.apiportal.ns.nl/reisinformatie-api/api/v2/departures"

    for attempt in range(max_retries):
        try:
            response = requests.get(
                url,
                params={"station": station},
                headers=headers,
                timeout=10
            )

            if response.status_code == 429:  # Rate limited
                wait_time = (attempt + 1) * 5
                print(f"Rate limited for {station}, waiting {wait_time}s...")
                time.sleep(wait_time)
                continue

            response.raise_for_status()
            return response.json().get("payload", {}).get("departures", [])

        except requests.exceptions.RequestException as e:
            print(f"Error fetching {station} (attempt {attempt + 1}/{max_retries}): {e}")
            if attempt < max_retries - 1:
                time.sleep(2 ** attempt)  # Exponential backoff

    return []  # Return empty on failure


def calculate_delay(planned: str, actual: str) -> int:
    """Calculate delay in seconds from two datetime strings."""
    if not planned or not actual:
        return 0

    try:
        planned_dt = dateparser.parse(planned)
        actual_dt = dateparser.parse(actual)
        diff = (actual_dt - planned_dt).total_seconds()
        return max(0, int(diff))  # No negative delays
    except (ValueError, TypeError):
        return 0


def build_event(station: str, dep: dict) -> dict:
    """Build a train departure event from API response."""
    planned = dep.get("plannedDateTime", "")
    actual = dep.get("actualDateTime", "")

    # Use delayInSeconds if present (NS API provides this)
    delay = dep.get("delayInSeconds")
    if delay is None:
        delay = calculate_delay(planned, actual)

    # Extract train number if available
    train_number = dep.get("trainNumber", "")

    return {
        "station": station,
        "train_category": dep.get("trainCategory", "Unknown"),
        "train_number": train_number,
        "direction": dep.get("direction", ""),
        "planned_departure": planned,
        "actual_departure": actual,
        "delay_seconds": delay,
        "status": dep.get("departureStatus", "UNKNOWN"),
        "cancelled": dep.get("cancelled", False),
        "ingested_at": datetime.now(timezone.utc).isoformat()
    }


def fetch_and_produce(station: str, producer) -> int:
    """Fetch departures for a station and produce to Kafka."""
    try:
        departures = fetch_departures(station)
        count = 0

        for dep in departures:
            event = build_event(station, dep)
            # Use station as key for partitioning
            producer.send(
                KAFKA_TOPIC,
                value=event,
                key=station.encode('utf-8')
            )
            count += 1

        return count

    except Exception as e:
        print(f"Error processing {station}: {e}")
        return 0


def produce_events():
    """Main producer loop - fetches departures for all stations and sends to Kafka."""
    from kafka import KafkaProducer

    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")

    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',           # Wait for all replicas
            retries=3,           # Retry on failure
            batch_size=16384,    # Batch messages
            linger_ms=10,        # Small delay to batch messages
            buffer_memory=33554432  # 32MB buffer
        )
        print("✅ Kafka producer connected")

    except Exception as e:
        print(f"❌ Failed to connect to Kafka: {e}")
        return

    print(f"Starting departure collection for {len(STATIONS)} stations...")
    print(f"Poll interval: {POLL_INTERVAL} seconds")

    try:
        while True:
            start_time = datetime.now()
            total_events = 0

            # Fetch in parallel to speed up collection
            with ThreadPoolExecutor(max_workers=4) as executor:
                futures = {
                    executor.submit(fetch_and_produce, station, producer): station
                    for station in STATIONS
                }

                for future in as_completed(futures):
                    station = futures[future]
                    try:
                        count = future.result()
                        total_events += count
                    except Exception as e:
                        print(f"Failed to process {station}: {e}")

            producer.flush()

            elapsed = (datetime.now() - start_time).total_seconds()
            print(f"[{datetime.now().strftime('%H:%M:%S')}] "
                  f"Collected {total_events} events from {len(STATIONS)} stations in {elapsed:.1f}s")

            print(f"--- Sleeping {POLL_INTERVAL} seconds ---")
            time.sleep(POLL_INTERVAL)

    except KeyboardInterrupt:
        print("\nShutting down producer...")
    finally:
        producer.close()
        print("Producer closed")


if __name__ == "__main__":
    produce_events()