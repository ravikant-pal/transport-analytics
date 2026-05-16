package com.ns.flink.process;

import com.ns.flink.model.EnrichedDeparture;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Generates alerts for delays and cancellations
 */
public class AlertGenerationFunction extends ProcessFunction<EnrichedDeparture, Map<String, Object>> {

    private static final Logger LOG = LoggerFactory.getLogger(AlertGenerationFunction.class);

    private static final int DELAY_THRESHOLD_SECONDS = 60;
    private static final int SEVERE_DELAY_THRESHOLD_SECONDS = 300;

    @Override
    public void processElement(EnrichedDeparture departure, Context ctx, Collector<Map<String, Object>> out) {
        try {
            // Check for severe delay (more than 5 minutes)
            if (departure.getDelaySeconds() != null &&
                departure.getDelaySeconds() > SEVERE_DELAY_THRESHOLD_SECONDS) {
                Map<String, Object> alert = createAlert(
                    "SEVERE_DELAY",
                    departure.getStationCode(),
                    departure.getStationName(),
                    departure.getDelaySeconds(),
                    "Train severely delayed: " + departure.getDelaySeconds() + " seconds"
                );
                out.collect(alert);
                LOG.warn("SEVERE DELAY ALERT: {} at {} - {} seconds",
                        departure.getStationCode(), departure.getStationName(), departure.getDelaySeconds());
            }
            // Check for regular delay
            else if (departure.getDelaySeconds() != null &&
                     departure.getDelaySeconds() > DELAY_THRESHOLD_SECONDS) {
                Map<String, Object> alert = createAlert(
                    "DELAY",
                    departure.getStationCode(),
                    departure.getStationName(),
                    departure.getDelaySeconds(),
                    "Train delayed: " + departure.getDelaySeconds() + " seconds"
                );
                out.collect(alert);
            }

            // Check for cancellation
            if (departure.getCancelled() != null && departure.getCancelled()) {
                Map<String, Object> alert = createAlert(
                    "CANCELLATION",
                    departure.getStationCode(),
                    departure.getStationName(),
                    0,
                    "Train cancelled"
                );
                out.collect(alert);
                LOG.warn("CANCELLATION ALERT: {} at {}",
                        departure.getStationCode(), departure.getStationName());
            }

        } catch (Exception e) {
            LOG.error("Failed to generate alert for departure: {}", departure, e);
        }
    }

    private Map<String, Object> createAlert(String type, String stationCode, String stationName,
                                            Integer delaySeconds, String message) {
        Map<String, Object> alert = new HashMap<>();
        alert.put("alert_type", type);
        alert.put("station_code", stationCode);
        alert.put("station_name", stationName);
        alert.put("delay_seconds", delaySeconds);
        alert.put("message", message);
        alert.put("timestamp", System.currentTimeMillis());
        return alert;
    }
}