package com.ns.flink.sink;

import com.ns.flink.model.EnrichedDeparture;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * PostgreSQL sink for persisting train departures
 */
public class PostgresDepartureSink extends RichSinkFunction<EnrichedDeparture> {

    private static final Logger LOG = LoggerFactory.getLogger(PostgresDepartureSink.class);

    private final String jdbcUrl;
    private final String username;
    private final String password;
    private transient Connection connection;
    private transient PreparedStatement statement;

    private static final String INSERT_SQL =
            "INSERT INTO departures " +
            "(station_code, station_name, station_city, train_category, train_number, " +
            "direction, planned_departure, actual_departure, delay_seconds, status, " +
            "cancelled, processing_timestamp, is_delayed, is_severely_delayed, is_cancelled) " +
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    public PostgresDepartureSink(String jdbcUrl, String username, String password) {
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
        statement = connection.prepareStatement(INSERT_SQL);
        LOG.info("PostgreSQL connection established");
    }

    @Override
    public void invoke(EnrichedDeparture departure, Context context) throws SQLException {
        try {
            statement.setString(1, departure.getStationCode());
            statement.setString(2, departure.getStationName());
            statement.setString(3, departure.getStationCity());
            statement.setString(4, departure.getTrainCategory());
            statement.setString(5, departure.getTrainNumber());
            statement.setString(6, departure.getDirection());
            statement.setString(7, departure.getPlannedDeparture());
            statement.setString(8, departure.getActualDeparture());
            statement.setInt(9, departure.getDelaySeconds() != null ? departure.getDelaySeconds() : 0);
            statement.setString(10, departure.getStatus());
            statement.setBoolean(11, departure.getCancelled() != null ? departure.getCancelled() : false);
            statement.setLong(12, departure.getProcessingTimestamp());
            statement.setBoolean(13, departure.getIsDelayed() != null ? departure.getIsDelayed() : false);
            statement.setBoolean(14, departure.getIsSeverelyDelayed() != null ? departure.getIsSeverelyDelayed() : false);
            statement.setBoolean(15, departure.getIsCancelled() != null ? departure.getIsCancelled() : false);

            statement.executeUpdate();
        } catch (SQLException e) {
            LOG.error("Failed to insert departure: {}", departure, e);
            throw e;
        }
    }

    @Override
    public void close() throws Exception {
        super.close();
        if (statement != null) statement.close();
        if (connection != null) connection.close();
        LOG.info("PostgreSQL connection closed");
    }
}