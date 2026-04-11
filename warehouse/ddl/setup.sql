-- Create database and schemas
CREATE DATABASE IF NOT EXISTS transport_analytics;
CREATE SCHEMA IF NOT EXISTS transport_analytics.raw;
CREATE SCHEMA IF NOT EXISTS transport_analytics.processed;

-- NS live departures (already created, this won't break anything)
CREATE TABLE IF NOT EXISTS transport_analytics.raw.ns_departures (
    station           VARCHAR,
    train_category    VARCHAR,
    direction         VARCHAR,
    planned_departure TIMESTAMP_TZ,
    actual_departure  TIMESTAMP_TZ,
    delay_seconds     INTEGER,
    status            VARCHAR,
    cancelled         BOOLEAN,
    ingested_at       TIMESTAMP_TZ,
    load_timestamp    TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
);

-- RDW batch vehicles
CREATE TABLE IF NOT EXISTS transport_analytics.raw.rdw_vehicles (
    kenteken                VARCHAR,
    voertuigsoort           VARCHAR,
    merk                    VARCHAR,
    handelsbenaming         VARCHAR,
    eerste_kleur            VARCHAR,
    inrichting              VARCHAR,
    aantal_deuren           INTEGER,
    aantal_zitplaatsen      INTEGER,
    cilinderinhoud          INTEGER,
    massa_rijklaar          INTEGER,
    catalogusprijs          INTEGER,
    datum_eerste_toelating  DATE,
    vervaldatum_apk         DATE,
    taxi_indicator          VARCHAR,
    wam_verzekerd           VARCHAR,
    export_indicator        VARCHAR,
    load_date               DATE DEFAULT CURRENT_DATE()
);

-- Aggregated delay summary
CREATE TABLE IF NOT EXISTS transport_analytics.processed.delay_summary (
    station           VARCHAR,
    date              DATE,
    train_category    VARCHAR,
    avg_delay_seconds FLOAT,
    max_delay_seconds INTEGER,
    total_departures  INTEGER,
    on_time_pct       FLOAT,
    processed_at      TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
);