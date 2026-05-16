package com.ns.flink.sink;

import com.ns.flink.process.WindowedAnalyticsFunction.StationMetric;
import com.ns.flink.process.WindowedAnalyticsFunction.SystemMetric;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * Sink for writing aggregated metrics to PostgreSQL
 */
public class MetricsPostgresSink extends RichSinkFunction<Object> {

    private static final Logger LOG = LoggerFactory.getLogger(MetricsPostgresSink.class);

    private final String jdbcUrl;
    private final String username;
    private final String password;
    private transient Connection connection;
    private transient PreparedStatement stationStmt;
    private transient PreparedStatement systemStmt;

    private static final String INSERT_STATION_METRIC =
            "INSERT INTO station_metrics " +
            "(station_code, station_name, date, hour, total_departures, delayed_departures, " +
            "severely_delayed_departures, cancelled_departures, avg_delay_seconds, max_delay_seconds, " +
            "on_time_percentage, processed_at) " +
            "VALUES (?, ?, CURRENT_DATE, EXTRACT(HOUR FROM NOW())::INT, ?, ?, ?, ?, ?, ?, ?, NOW()) " +
            "ON CONFLICT (station_code, date, hour) DO UPDATE SET " +
            "total_departures = EXCLUDED.total_departures, " +
            "delayed_departures = EXCLUDED.delayed_departures, " +
            "severely_delayed_departures = EXCLUDED.severely_delayed_departures, " +
            "cancelled_departures = EXCLUDED.cancelled_departures, " +
            "avg_delay_seconds = EXCLUDED.avg_delay_seconds, " +
            "max_delay_seconds = EXCLUDED.max_delay_seconds, " +
            "on_time_percentage = EXCLUDED.on_time_percentage, " +
            "processed_at = NOW()";

    private static final String INSERT_SYSTEM_METRIC =
            "INSERT INTO system_metrics " +
            "(window_end, total_departures, total_delay, max_delay, delayed_departures, " +
            "severely_delayed_departures, cancelled_departures, active_stations, " +
            "avg_delay_seconds, on_time_percentage, created_at) " +
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())";

    public MetricsPostgresSink(String jdbcUrl, String username, String password) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        Class.forName("org.postgresql.Driver");
        connection = DriverManager.getConnection(jdbcUrl, username, password);
        connection.setAutoCommit(true);
        stationStmt = connection.prepareStatement(INSERT_STATION_METRIC);
        systemStmt = connection.prepareStatement(INSERT_SYSTEM_METRIC);
        LOG.info("Metrics PostgreSQL connection established");
    }

    @Override
    public void invoke(Object metric, Context context) throws SQLException {
        try {
            if (metric instanceof StationMetric) {
                writeStationMetric((StationMetric) metric);
            } else if (metric instanceof SystemMetric) {
                writeSystemMetric((SystemMetric) metric);
            }
        } catch (SQLException e) {
            LOG.error("Failed to write metric: {}", metric, e);
            throw e;
        }
    }

    private void writeStationMetric(StationMetric m) throws SQLException {
        stationStmt.setString(1, m.stationCode);
        stationStmt.setString(2, m.stationName);
        stationStmt.setInt(3, m.totalDepartures);
        stationStmt.setInt(4, m.delayedDepartures);
        stationStmt.setInt(5, m.severelyDelayedDepartures);
        stationStmt.setInt(6, m.cancellations);
        stationStmt.setDouble(7, m.avgDelaySeconds);
        stationStmt.setInt(8, m.maxDelay);
        stationStmt.setDouble(9, m.onTimePercentage);
        stationStmt.executeUpdate();

        LOG.debug("Wrote station metric: {}", m);
    }

    private void writeSystemMetric(SystemMetric m) throws SQLException {
        systemStmt.setLong(1, m.windowEnd);
        systemStmt.setInt(2, m.totalDepartures);
        systemStmt.setLong(3, m.totalDelay);
        systemStmt.setInt(4, m.maxDelay);
        systemStmt.setInt(5, m.delayedDepartures);
        systemStmt.setInt(6, m.severelyDelayedDepartures);
        systemStmt.setInt(7, m.cancelledDepartures);
        systemStmt.setInt(8, m.activeStations);
        systemStmt.setDouble(9, m.avgDelaySeconds);
        systemStmt.setDouble(10, m.onTimePercentage);
        systemStmt.executeUpdate();

        LOG.info("Wrote system metric: departures={}, avgDelay={}s, onTime={}%",
                m.totalDepartures, m.avgDelaySeconds, m.onTimePercentage);
    }

    @Override
    public void close() throws Exception {
        super.close();
        if (stationStmt != null) stationStmt.close();
        if (systemStmt != null) systemStmt.close();
        if (connection != null) connection.close();
        LOG.info("Metrics PostgreSQL connection closed");
    }
}