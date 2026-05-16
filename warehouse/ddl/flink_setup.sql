-- PostgreSQL schema for Flink-based train tracking
-- Run this after PostgreSQL container starts

-- Drop existing tables (if needed for fresh start)
DROP TABLE IF EXISTS departures CASCADE;
DROP TABLE IF EXISTS alerts CASCADE;
DROP TABLE IF EXISTS station_metrics CASCADE;
DROP TABLE IF EXISTS system_metrics CASCADE;

-- ─────────────────────────────────────────────────────────────────────────────
-- Departures table - stores all processed train departures
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE departures (
    id SERIAL PRIMARY KEY,
    station_code VARCHAR(10) NOT NULL,
    station_name VARCHAR(100) NOT NULL,
    station_city VARCHAR(100),
    train_category VARCHAR(50),
    train_number VARCHAR(20),
    direction VARCHAR(200),
    planned_departure TIMESTAMP,
    actual_departure TIMESTAMP,
    delay_seconds INTEGER DEFAULT 0,
    status VARCHAR(50),
    cancelled BOOLEAN DEFAULT FALSE,
    processing_timestamp BIGINT NOT NULL,
    is_delayed BOOLEAN DEFAULT FALSE,
    is_severely_delayed BOOLEAN DEFAULT FALSE,
    is_cancelled BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for efficient querying
CREATE INDEX idx_departures_station_time ON departures(station_code, processing_timestamp DESC);
CREATE INDEX idx_departures_delayed ON departures(is_delayed) WHERE is_delayed = TRUE;
CREATE INDEX idx_departures_cancelled ON departures(is_cancelled) WHERE is_cancelled = TRUE;
CREATE INDEX idx_departures_delay ON departures(delay_seconds) WHERE delay_seconds > 0;

-- ─────────────────────────────────────────────────────────────────────────────
-- Alerts table - stores generated alerts
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE alerts (
    id SERIAL PRIMARY KEY,
    alert_type VARCHAR(50) NOT NULL,
    station_code VARCHAR(10) NOT NULL,
    station_name VARCHAR(100),
    delay_seconds INTEGER,
    message TEXT,
    timestamp BIGINT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_alerts_station_type ON alerts(station_code, alert_type);
CREATE INDEX idx_alerts_timestamp ON alerts(timestamp DESC);

-- ─────────────────────────────────────────────────────────────────────────────
-- Station metrics - aggregated metrics per station
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE station_metrics (
    id SERIAL PRIMARY KEY,
    station_code VARCHAR(10) NOT NULL,
    station_name VARCHAR(100),
    date DATE NOT NULL,
    hour INTEGER,
    total_departures INTEGER DEFAULT 0,
    delayed_departures INTEGER DEFAULT 0,
    severely_delayed_departures INTEGER DEFAULT 0,
    cancelled_departures INTEGER DEFAULT 0,
    avg_delay_seconds FLOAT,
    max_delay_seconds INTEGER,
    on_time_percentage FLOAT,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(station_code, date, hour)
);

CREATE INDEX idx_station_metrics_date ON station_metrics(date DESC);
CREATE INDEX idx_station_metrics_station_date ON station_metrics(station_code, date DESC);

-- ─────────────────────────────────────────────────────────────────────────────
-- System-wide metrics - aggregated metrics across all stations
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE system_metrics (
    id SERIAL PRIMARY KEY,
    window_end BIGINT NOT NULL,
    total_departures INTEGER DEFAULT 0,
    total_delay BIGINT DEFAULT 0,
    max_delay INTEGER DEFAULT 0,
    delayed_departures INTEGER DEFAULT 0,
    severely_delayed_departures INTEGER DEFAULT 0,
    cancelled_departures INTEGER DEFAULT 0,
    active_stations INTEGER DEFAULT 0,
    avg_delay_seconds FLOAT,
    on_time_percentage FLOAT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_system_metrics_window ON system_metrics(window_end DESC);

-- ─────────────────────────────────────────────────────────────────────────────
-- Real-time station state - current state per station (for Redis-like queries)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE station_state (
    station_code VARCHAR(10) PRIMARY KEY,
    station_name VARCHAR(100),
    station_city VARCHAR(100),
    last_train_category VARCHAR(50),
    last_direction VARCHAR(200),
    last_delay_seconds INTEGER,
    last_status VARCHAR(50),
    last_cancelled BOOLEAN,
    last_update BIGINT NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Insert initial station data (for 12 stations)
INSERT INTO station_state (station_code, station_name, station_city, last_update) VALUES
('ASD', 'Amsterdam Centraal', 'Amsterdam', EXTRACT(EPOCH FROM NOW())::BIGINT),
('RTD', 'Rotterdam Centraal', 'Rotterdam', EXTRACT(EPOCH FROM NOW())::BIGINT),
('UT', 'Utrecht Centraal', 'Utrecht', EXTRACT(EPOCH FROM NOW())::BIGINT),
('EHV', 'Eindhoven Centraal', 'Eindhoven', EXTRACT(EPOCH FROM NOW())::BIGINT),
('DH', 'Den Haag Centraal', 'Den Haag', EXTRACT(EPOCH FROM NOW())::BIGINT),
('ASDM', 'Amsterdam Muiderpoort', 'Amsterdam', EXTRACT(EPOCH FROM NOW())::BIGINT),
('ASDZ', 'Amsterdam Sloterdijk', 'Amsterdam', EXTRACT(EPOCH FROM NOW())::BIGINT),
('GSB', 'Gouda', 'Gouda', EXTRACT(EPOCH FROM NOW())::BIGINT),
('HL', 'Hilversum', 'Hilversum', EXTRACT(EPOCH FROM NOW())::BIGINT),
('ALM', 'Almere Centrum', 'Almere', EXTRACT(EPOCH FROM NOW())::BIGINT),
('ZWN', 'Zaandam', 'Zaandam', EXTRACT(EPOCH FROM NOW())::BIGINT),
('SCH', 'Schiphol Airport', 'Schiphol', EXTRACT(EPOCH FROM NOW())::BIGINT);

-- ─────────────────────────────────────────────────────────────────────────────
-- Create a view for current station statuses (for API queries)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW current_station_status AS
SELECT
    station_code,
    station_name,
    station_city,
    last_train_category,
    last_direction,
    last_delay_seconds,
    last_status,
    last_cancelled,
    to_timestamp(last_update) as last_update_time
FROM station_state
ORDER BY station_name;

-- Grant permissions
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO transport;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO transport;