# DEVELOPER.md — Setup & Operations Guide

This document covers everything you need to get the pipeline running locally from scratch.

---

## Prerequisites

| Tool | Version | Purpose |
|------|---------|---------|
| Docker Desktop | Latest | Runs all services |
| VS Code | Latest | Code editor |
| Snowflake account | Free trial | Cloud data warehouse |
| NS API key | Free | Live train data |

No local Python installation required — all Python runs inside Docker containers.

---

## Folder Structure

```
transport-analytics/
│
├── dags/                            ← Airflow DAG definitions
│   ├── ns_pipeline_dag.py           ← Hourly: freshness check + delay aggregation
│   └── rdw_pipeline_dag.py          ← Daily 2am: fetch RDW + load to Snowflake
│
├── ingestion/                       ← Data source connectors
│   ├── kafka_producer.py            ← Polls NS API every 60s, writes to Kafka
│   ├── kafka_consumer.py            ← Legacy Python consumer (kept for reference)
│   └── rdw_batch.py                 ← Fetches 10,000 RDW records, saves to /tmp
│
├── processing/                      ← Transformation layer
│   ├── streaming_job.py             ← PySpark Structured Streaming (Kafka → Snowflake)
│   ├── rdw_loader.py                ← Reads /tmp/rdw_raw.json, loads to Snowflake
│   └── batch_job.py                 ← PySpark batch skeleton (future use)
│
├── quality/
│   └── run_checks.py                ← 6 data quality checks against ns_departures
│
├── warehouse/
│   └── ddl/
│       └── setup.sql                ← All Snowflake CREATE TABLE statements
│
├── dashboard/                       ← Metabase screenshots for README
│
├── data/                            ← Local scratch space (gitignored)
│   └── rdw_raw.json                 ← Downloaded by rdw_batch.py
│
├── docker-compose.yml               ← Defines all services
├── requirements.txt                 ← Python dependencies
├── .env                             ← Your credentials (never commit this)
├── .env.example                     ← Credential template (safe to commit)
├── README.md                        ← Project overview
└── DEVELOPER.md                     ← This file
```

---

## Where to Find What

| You want to... | Look here |
|----------------|-----------|
| Change how NS events are fetched | `ingestion/kafka_producer.py` → `fetch_departures()` |
| Add a new station to monitor | `ingestion/kafka_producer.py` → `STATIONS` list |
| Change streaming batch interval | `processing/streaming_job.py` → `.trigger(processingTime=...)` |
| Change Snowflake table schema | `warehouse/ddl/setup.sql` + update loader |
| Add a new data quality check | `quality/run_checks.py` → `run_checks()` function |
| Change RDW batch schedule | `dags/rdw_pipeline_dag.py` → `schedule_interval` |
| Change freshness threshold | `dags/ns_pipeline_dag.py` → `check_data_freshness()` |
| Add a new Metabase chart | Connect to `processed.delay_summary` or `raw.ns_departures` |

---

## Step 1 — Credentials Setup

Copy the example file and fill in your values:

```
NS_API_KEY=your_ns_key_here
SNOWFLAKE_ACCOUNT=xxxxxxxx-xxxxxxxx
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_DATABASE=transport_analytics
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
```

Get your Snowflake account identifier from your account URL:
`https://xxxxxxxx-xxxxxxxx.snowflakecomputing.com` → use `xxxxxxxx-xxxxxxxx`

Get your NS API key from: `https://apiportal.ns.nl` → My Apps → Add App → Subscribe to NS-App

---

## Step 2 — Start Infrastructure

```powershell
docker-compose up -d
```

Wait 30 seconds for all services to initialise, then verify:

| Service | URL | Expected |
|---------|-----|---------|
| Kafka UI | http://localhost:8080 | Shows "local" cluster |
| Airflow | http://localhost:8081 | Login: admin / admin |
| Metabase | http://localhost:3000 | Setup or dashboard screen |
| Spark Master | http://localhost:8082 | Shows 1 worker alive |
| Spark Worker | http://localhost:8083 | Worker status page |

---

## Step 3 — Snowflake Setup

Open a Snowflake worksheet and run the full DDL from `warehouse/ddl/setup.sql`.

This creates:
- `transport_analytics` database
- `raw` schema with `ns_departures` and `rdw_vehicles` tables
- `processed` schema with `delay_summary` table

---

## Step 4 — Create Kafka Topic

Run once after starting Docker (topic is lost on `docker-compose down`):

```powershell
docker exec kafka kafka-topics --create `
  --topic ns-departures `
  --bootstrap-server localhost:9092 `
  --partitions 1 `
  --replication-factor 1
```

Verify it exists:
```powershell
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

---

## Step 5 — Connect Spark to Main Network

Run once after starting Docker (needed so Spark can reach Kafka):

```powershell
docker network connect transport-analytics_default spark-master
docker network connect transport-analytics_default spark-worker
```

Verify Kafka is reachable from Spark:
```powershell
docker exec spark-master curl -v kafka:29092
```
You should see `Connected to kafka` — empty reply is expected (Kafka speaks binary, not HTTP).

---

## Step 6 — Load Snowflake credentials into PowerShell

```powershell
Get-Content .env | ForEach-Object {
  if ($_ -match "^(.*?)=(.*)$") {
    [System.Environment]::SetEnvironmentVariable($matches[1], $matches[2])
  }
}
```

---

## Step 7 — Start the Speed Layer (3 terminals)

Open three separate VS Code terminals and run one command per terminal:

**Terminal 1 — Kafka producer (NS API → Kafka):**
```powershell
docker run --rm `
  --network transport-analytics_default `
  -v ${PWD}:/app -w /app `
  python:3.11 `
  sh -c "pip install requests kafka-python python-dateutil -q && python -u ingestion/kafka_producer.py"
```

Expected output every 60 seconds:
```
[12:06:05] Sent 40 events for ASD
[12:06:06] Sent 38 events for RTD
[12:06:07] Sent 40 events for UT
[12:06:08] Sent 31 events for EHV
--- Sleeping 60 seconds ---
```

**Terminal 2 — PySpark Streaming (Kafka → Snowflake):**
```powershell
docker exec spark-master /opt/spark/bin/spark-submit `
  --master local[2] `
  --conf "spark.jars.ivy=/tmp/.ivy2" `
  --packages "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,net.snowflake:spark-snowflake_2.12:2.14.0-spark_3.4,net.snowflake:snowflake-jdbc:3.13.30" `
  --conf "spark.driver.memory=2g" `
  --conf "spark.executor.memory=1g" `
  --conf "spark.snowflake.account=$env:SNOWFLAKE_ACCOUNT" `
  --conf "spark.snowflake.user=$env:SNOWFLAKE_USER" `
  --conf "spark.snowflake.password=$env:SNOWFLAKE_PASSWORD" `
  /opt/processing/streaming_job.py
```

Expected output every 30 seconds:
```
✅ Spark session created
✅ Kafka stream connected
✅ Streaming query started — waiting for data...
✅ Batch 1: wrote 149 rows to Snowflake
```

---

## Step 8 — Run the Batch Layer (Airflow)

1. Go to http://localhost:8081
2. Login with admin / admin
3. Toggle **rdw_batch_pipeline** ON → click ▶ to trigger manually
4. Toggle **ns_streaming_monitor** ON → click ▶ to trigger manually
5. Watch both DAGs go green in Graph view

The `rdw_batch_pipeline` runs the full RDW fetch + Snowflake load.
The `ns_streaming_monitor` checks data freshness + builds delay summary.

---

## Step 9 — Run Data Quality Checks

```powershell
docker run --rm `
  -v ${PWD}:/app -w /app `
  python:3.11 `
  sh -c "pip install snowflake-connector-python pandas python-dotenv -q && python -u quality/run_checks.py"
```

All 6 checks should pass when the producer and streaming job are running:
```
✅ No null stations
✅ All station codes valid
✅ No negative delays
✅ All delays within sane range
✅ No null planned departures
✅ Data is fresh — latest row is 2 minutes old
--- Quality Check Summary ---
✅ All quality checks passed!
```

---

## Step 10 — Metabase Dashboard

1. Go to http://localhost:3000
2. Settings → Databases → Add → Snowflake → fill credentials
3. The 4 charts are already saved — open **Dutch Transport Analytics** dashboard

---

## Service Ports Reference

| Service | Port | UI |
|---------|------|-----|
| Kafka broker | 9092 | — |
| Kafka UI | 8080 | http://localhost:8080 |
| Airflow | 8081 | http://localhost:8081 |
| Spark master | 7077 | — |
| Spark master UI | 8082 | http://localhost:8082 |
| Spark worker UI | 8083 | http://localhost:8083 |
| Spark app UI | 4040 | http://localhost:4040 (only when job runs) |
| Metabase | 3000 | http://localhost:3000 |

---

## Common Issues

**Kafka topic missing after restart**
`docker-compose down` wipes Kafka state. Re-run Step 4 after every restart.

**Spark can't reach Kafka**
Re-run Step 5. The network connection is lost on `docker-compose down`.

**PySpark freshness check fails in Airflow**
The producer and streaming job must both be running. Start them in Steps 7 before triggering the DAG.

**Snowflake credentials missing in PowerShell**
Re-run Step 6 to reload `.env` into the current PowerShell session.

**Airflow can't find rdw_raw.json**
Ensure `rdw_batch.py` writes to `/tmp/rdw_raw.json` and `rdw_loader.py` reads from the same path.

---

## Daily Restart Checklist

When resuming development after a machine restart:

```
1. docker-compose up -d
2. docker exec kafka kafka-topics --create --topic ns-departures --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
3. docker network connect transport-analytics_default spark-master
4. docker network connect transport-analytics_default spark-worker
5. Load .env into PowerShell (Step 6)
6. Start producer (Terminal 1)
7. Start PySpark streaming (Terminal 2)
8. Trigger DAGs in Airflow UI
```