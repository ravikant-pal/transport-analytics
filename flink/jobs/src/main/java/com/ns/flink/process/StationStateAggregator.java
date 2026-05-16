package com.ns.flink.process;

import com.ns.flink.model.EnrichedDeparture;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * Stateful function that maintains running statistics per station.
 * Uses keyed state to track:
 * - Count of departures
 * - Sum of delays
 * - Max delay
 * - Count of cancellations
 * - Recent departures (for caching)
 */
public class StationStateAggregator extends ProcessFunction<EnrichedDeparture, EnrichedDeparture> {

    private static final Logger LOG = LoggerFactory.getLogger(StationStateAggregator.class);

    // State descriptors
    private final ValueStateDescriptor<Integer> countDesc =
            new ValueStateDescriptor<>("count", TypeInformation.of(Integer.class));

    private final ValueStateDescriptor<Long> delaySumDesc =
            new ValueStateDescriptor<>("delaySum", TypeInformation.of(Long.class));

    private final ValueStateDescriptor<Integer> maxDelayDesc =
            new ValueStateDescriptor<>("maxDelay", TypeInformation.of(Integer.class));

    private final ValueStateDescriptor<Integer> cancelCountDesc =
            new ValueStateDescriptor<>("cancelCount", TypeInformation.of(Integer.class));

    private final ValueStateDescriptor<List<String>> recentDeparturesDesc =
            new ValueStateDescriptor<>("recentDepartures",
                    TypeInformation.of(new org.apache.flink.api.java.typeutils.TypeInformation<List<String>>() {}));

    private final ValueStateDescriptor<Long> lastUpdateDesc =
            new ValueStateDescriptor<>("lastUpdate", TypeInformation.of(Long.class));

    private static final int MAX_RECENT_DEPARTURES = 100;

    private transient ValueState<Integer> countState;
    private transient ValueState<Long> delaySumState;
    private transient ValueState<Integer> maxDelayState;
    private transient ValueState<Integer> cancelCountState;
    private transient ListState<String> recentDeparturesState;
    private transient ValueState<Long> lastUpdateState;

    @Override
    public void open(Configuration parameters) {
        countState = getRuntimeContext().getState(countDesc);
        delaySumState = getRuntimeContext().getState(delaySumDesc);
        maxDelayState = getRuntimeContext().getState(maxDelayDesc);
        cancelCountState = getRuntimeContext().getState(cancelCountDesc);
        recentDeparturesState = getRuntimeContext().getListState(recentDeparturesDesc);
        lastUpdateState = getRuntimeContext().getState(lastUpdateDesc);
    }

    @Override
    public void processElement(EnrichedDeparture departure, Context ctx, Collector<EnrichedDeparture> out) {
        try {
            String stationCode = departure.getStationCode();

            // Update count
            Integer currentCount = countState.value();
            if (currentCount == null) currentCount = 0;
            countState.update(currentCount + 1);

            // Update delay sum
            Long currentDelaySum = delaySumState.value();
            if (currentDelaySum == null) currentDelaySum = 0L;
            int delay = departure.getDelaySeconds() != null ? departure.getDelaySeconds() : 0;
            delaySumState.update(currentDelaySum + delay);

            // Update max delay
            Integer currentMax = maxDelayState.value();
            if (currentMax == null || delay > currentMax) {
                maxDelayState.update(delay);
            }

            // Update cancellation count
            if (departure.getIsCancelled() != null && departure.getIsCancelled()) {
                Integer currentCancels = cancelCountState.value();
                if (currentCancels == null) currentCancels = 0;
                cancelCountState.update(currentCancels + 1);
            }

            // Update recent departures list
            recentDeparturesState.add(String.format("%s|%s|%d",
                    departure.getTrainCategory(),
                    departure.getDirection(),
                    departure.getDelaySeconds()));

            // Keep only last N departures
            List<String> recent = new ArrayList<>();
            for (String s : recentDeparturesState.get()) {
                recent.add(s);
            }
            if (recent.size() > MAX_RECENT_DEPARTURES) {
                recent = recent.subList(recent.size() - MAX_RECENT_DEPARTURES, recent.size());
                recentDeparturesState.clear();
                recentDeparturesState.addAll(recent);
            }

            // Update last update timestamp
            lastUpdateState.update(System.currentTimeMillis());

            // Add state metrics to the departure for downstream processing
            departure.setProcessingTimestamp(System.currentTimeMillis());

            out.collect(departure);

            // Log state periodically
            if ((currentCount + 1) % 100 == 0) {
                LOG.info("Station {} - Count: {}, Avg Delay: {}s, Max: {}s, Cancelled: {}",
                        stationCode, currentCount + 1,
                        (currentDelaySum + delay) / (currentCount + 1),
                        maxDelayState.value(), cancelCountState.value());
            }

        } catch (Exception e) {
            LOG.error("Error in state aggregation: {}", e.getMessage());
            // Still emit the departure even if state update fails
            out.collect(departure);
        }
    }

    /**
     * Get current statistics for a station (callable from outside)
     */
    public StationStats getStationStats(String stationCode) throws Exception {
        // Note: This requires access to the state which is only available during processing
        // For external queries, use the API layer with Redis/PostgreSQL
        return null; // Implemented via API
    }

    public static class StationStats {
        public int count;
        public long delaySum;
        public int maxDelay;
        public int cancelCount;
        public long lastUpdate;
        public double avgDelay;

        public StationStats(int count, long delaySum, int maxDelay, int cancelCount, long lastUpdate) {
            this.count = count;
            this.delaySum = delaySum;
            this.maxDelay = maxDelay;
            this.cancelCount = cancelCount;
            this.lastUpdate = lastUpdate;
            this.avgDelay = count > 0 ? (double) delaySum / count : 0;
        }
    }
}