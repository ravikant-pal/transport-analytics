-- Storage Layer Strategy for NS Train Tracking System
-- This file defines partitioning, retention, and data lifecycle policies

-- ============================================================================
-- PARTITIONING STRATEGY
-- ============================================================================

-- Partition the departures table by month for efficient querying and maintenance

-- First, create the partitioned departure table
CREATE TABLE IF NOT EXISTS departures_partitioned (
    id SERIAL,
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
) PARTITION BY RANGE (processing_timestamp);

-- Create partitions for the next 12 months
-- Adjust dates as needed
CREATE TABLE IF NOT EXISTS departures_2025_05 PARTITION OF departures_partitioned
    FOR VALUES FROM (1704067200000) TO (1706649600000); -- May 2025

CREATE TABLE IF NOT EXISTS departures_2025_06 PARTITION OF departures_partitioned
    FOR VALUES FROM (1706649600000) TO (1709232000000); -- June 2025

-- For now, use the non-partitioned table as default
-- Uncomment the following to switch to partitioned table:
-- ALTER TABLE departures RENAME TO departures_backup;
-- ALTER TABLE departures_partitioned RENAME TO departures;

-- ============================================================================
-- RETENTION POLICY
-- ============================================================================

-- Create a function to clean old data
CREATE OR REPLACE FUNCTION cleanup_old_data()
RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
    -- Delete departures older than 90 days
    DELETE FROM departures
    WHERE processing_timestamp < (EXTRACT(EPOCH FROM NOW())::BIGINT - 90 * 24 * 60 * 60) * 1000;

    -- Delete alerts older than 30 days
    DELETE FROM alerts
    WHERE timestamp < (EXTRACT(EPOCH FROM NOW())::BIGINT - 30 * 24 * 60 * 60) * 1000;

    -- Delete station metrics older than 365 days
    DELETE FROM station_metrics
    WHERE date < CURRENT_DATE - INTERVAL '365 days';

    -- Delete system metrics older than 365 days
    DELETE FROM system_metrics
    WHERE created_at < CURRENT_DATE - INTERVAL '365 days';

    -- Vacuum to reclaim space
    VACUUM departures;
    VACUUM alerts;
    VACUUM station_metrics;
    VACUUM system_metrics;
END;
$$;

-- Create a cron job to run cleanup (manual for now)
-- To automate, add this to your Airflow DAG or cron

-- ============================================================================
-- MATERIALIZED VIEWS FOR PERFORMANCE
-- ============================================================================

-- Current day summary by station
CREATE MATERIALIZED VIEW IF NOT EXISTS station_daily_summary AS
SELECT
    station_code,
    station_name,
    CURRENT_DATE as date,
    COUNT(*) as total_departures,
    COUNT(*) FILTER (WHERE delay_seconds > 0) as delayed_departures,
    COUNT(*) FILTER (WHERE delay_seconds > 300) as severely_delayed,
    COUNT(*) FILTER (WHERE cancelled = TRUE) as cancellations,
    ROUND(AVG(delay_seconds), 2) as avg_delay_seconds,
    MAX(delay_seconds) as max_delay_seconds,
    ROUND(
        COUNT(*) FILTER (WHERE delay_seconds = 0 OR delay_seconds IS NULL)::numeric /
        NULLIF(COUNT(*), 0) * 100, 2
    ) as on_time_percentage
FROM departures
WHERE processing_timestamp > (EXTRACT(EPOCH FROM NOW())::BIGINT - 24 * 60 * 60 * 1000) * 1000
GROUP BY station_code, station_name
WITH DATA;

-- Index for materialized view refresh
CREATE UNIQUE INDEX IF NOT EXISTS idx_station_daily_summary
ON station_daily_summary(station_code, date);

-- Refresh function
CREATE OR REPLACE FUNCTION refresh_station_daily_summary()
RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
    REFRESH MATERIALIZED VIEW CONCURRENTLY station_daily_summary;
END;
$$;

-- ============================================================================
-- ANALYTIC VIEWS
-- ============================================================================

-- Station performance trend (last 7 days)
CREATE MATERIALIZED VIEW IF NOT EXISTS station_weekly_trend AS
SELECT
    station_code,
    station_name,
    date,
    total_departures,
    delayed_departures,
    cancellations,
    avg_delay_seconds,
    on_time_percentage
FROM station_metrics
WHERE date >= CURRENT_DATE - INTERVAL '7 days'
ORDER BY station_code, date
WITH DATA;

CREATE UNIQUE INDEX IF NOT EXISTS idx_station_weekly_trend
ON station_weekly_trend(station_code, date);

-- ============================================================================
-- DATA EXPORT TABLES (for reporting)
-- ============================================================================

-- Monthly station report
CREATE TABLE IF NOT EXISTS monthly_station_report (
    id SERIAL PRIMARY KEY,
    station_code VARCHAR(10) NOT NULL,
    station_name VARCHAR(100),
    report_year INTEGER NOT NULL,
    report_month INTEGER NOT NULL,
    total_departures INTEGER,
    delayed_departures INTEGER,
    severely_delayed_departures INTEGER,
    cancelled_departures INTEGER,
    avg_delay_seconds FLOAT,
    max_delay_seconds INTEGER,
    on_time_percentage FLOAT,
    generated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(station_code, report_year, report_month)
);

-- ============================================================================
-- QUOTA MANAGEMENT
-- ============================================================================

-- Create a function to check storage usage
CREATE OR REPLACE FUNCTION get_storage_info()
RETURNS TABLE (table_name text, row_count bigint, total_size text)
LANGUAGE plpgsql
AS $$
BEGIN
    RETURN QUERY
    SELECT
        'departures'::text,
        COUNT(*)::bigint,
        pg_size_pretty(pg_total_relation_size('departures'))
    FROM departures
    UNION ALL
    SELECT
        'alerts'::text,
        COUNT(*)::bigint,
        pg_size_pretty(pg_total_relation_size('alerts'))
    FROM alerts
    UNION ALL
    SELECT
        'station_metrics'::text,
        COUNT(*)::bigint,
        pg_size_pretty(pg_total_relation_size('station_metrics'))
    FROM station_metrics;
END;
$$;

-- Grant permissions
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO transport;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO transport;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO transport;