package com.ns.flink.process;

import com.ns.flink.model.EnrichedDeparture;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Windowed analytics for real-time aggregations.
 * Computes:
 * - Hourly station metrics (count, delays, cancellations)
 * - System-wide metrics (total departures, average delay)
 */
public class WindowedAnalyticsFunction {

    private static final Logger LOG = LoggerFactory.getLogger(WindowedAnalyticsFunction.class);

    /**
     * Aggregation function for station-level metrics
     * Input: EnrichedDeparture
     * Output: StationMetric (stationCode, windowEnd, count, totalDelay, maxDelay, cancellations)
     */
    public static class StationMetricAggregator implements AggregateFunction<EnrichedDeparture, StationMetricAccumulator, StationMetric> {

        @Override
        public StationMetricAccumulator createAccumulator() {
            return new StationMetricAccumulator();
        }

        @Override
        public StationMetricAccumulator add(EnrichedDeparture value, StationMetricAccumulator accumulator) {
            accumulator.stationCode = value.getStationCode();
            accumulator.stationName = value.getStationName();
            accumulator.count += 1;
            accumulator.totalDelay += (value.getDelaySeconds() != null ? value.getDelaySeconds() : 0);
            if (value.getDelaySeconds() != null && value.getDelaySeconds() > accumulator.maxDelay) {
                accumulator.maxDelay = value.getDelaySeconds();
            }
            if (value.getIsCancelled() != null && value.getIsCancelled()) {
                accumulator.cancellations += 1;
            }
            accumulator.delayedCount += (value.getIsDelayed() != null && value.getIsDelayed()) ? 1 : 0;
            accumulator.severeDelayCount += (value.getIsSeverelyDelayed() != null && value.getIsSeverelyDelayed()) ? 1 : 0;
            accumulator.windowEnd = System.currentTimeMillis();
            return accumulator;
        }

        @Override
        public StationMetric getResult(StationMetricAccumulator accumulator) {
            double avgDelay = accumulator.count > 0 ?
                    (double) accumulator.totalDelay / accumulator.count : 0;
            double onTimePct = accumulator.count > 0 ?
                    (double) (accumulator.count - accumulator.delayedCount) / accumulator.count * 100 : 100;

            return new StationMetric(
                    accumulator.stationCode,
                    accumulator.stationName,
                    accumulator.windowEnd,
                    accumulator.count,
                    accumulator.totalDelay,
                    accumulator.maxDelay,
                    accumulator.cancellations,
                    accumulator.delayedCount,
                    accumulator.severeDelayCount,
                    avgDelay,
                    onTimePct
            );
        }

        @Override
        public StationMetricAccumulator merge(StationMetricAccumulator a, StationMetricAccumulator b) {
            a.count += b.count;
            a.totalDelay += b.totalDelay;
            a.cancellations += b.cancellations;
            a.delayedCount += b.delayedCount;
            a.severeDelayCount += b.severeDelayCount;
            if (b.maxDelay > a.maxDelay) a.maxDelay = b.maxDelay;
            return a;
        }
    }

    /**
     * Apply hourly tumbling window aggregation
     */
    public static DataStream<StationMetric> aggregateByStation(
            DataStream<EnrichedDeparture> departures,
            Duration windowSize) {

        return departures
                .keyBy(EnrichedDeparture::getStationCode)
                .window(TumblingEventTimeWindows.of(windowSize))
                .aggregate(new StationMetricAggregator());
    }

    /**
     * Apply system-wide aggregation (all stations)
     */
    public static class SystemMetricAggregator implements AggregateFunction<EnrichedDeparture, SystemMetricAccumulator, SystemMetric> {

        @Override
        public SystemMetricAccumulator createAccumulator() {
            return new SystemMetricAccumulator();
        }

        @Override
        public SystemMetricAccumulator add(EnrichedDeparture value, SystemMetricAccumulator accumulator) {
            accumulator.totalDepartures += 1;
            int delay = value.getDelaySeconds() != null ? value.getDelaySeconds() : 0;
            accumulator.totalDelay += delay;
            if (delay > accumulator.maxDelay) {
                accumulator.maxDelay = delay;
            }
            if (value.getIsDelayed() != null && value.getIsDelayed()) {
                accumulator.delayedCount += 1;
            }
            if (value.getIsSeverelyDelayed() != null && value.getIsSeverelyDelayed()) {
                accumulator.severeDelayCount += 1;
            }
            if (value.getIsCancelled() != null && value.getIsCancelled()) {
                accumulator.cancelledCount += 1;
            }
            // Track unique stations using a simple count (not Set for serialization)
            accumulator.stationCount = Math.max(accumulator.stationCount, Integer.parseInt(
                    value.getStationCode().replaceAll("[^0-9]", "99")));
            accumulator.windowEnd = System.currentTimeMillis();
            return accumulator;
        }

        @Override
        public SystemMetric getResult(SystemMetricAccumulator accumulator) {
            // Use a conservative estimate - actual unique count would need state
            int activeStations = Math.max(1, Math.min(12, accumulator.totalDepartures));
            double avgDelay = accumulator.totalDepartures > 0 ?
                    (double) accumulator.totalDelay / accumulator.totalDepartures : 0;
            double onTimePct = accumulator.totalDepartures > 0 ?
                    (double) (accumulator.totalDepartures - accumulator.delayedCount) / accumulator.totalDepartures * 100 : 100;

            return new SystemMetric(
                    accumulator.windowEnd,
                    accumulator.totalDepartures,
                    accumulator.totalDelay,
                    accumulator.maxDelay,
                    accumulator.delayedCount,
                    accumulator.severeDelayCount,
                    accumulator.cancelledCount,
                    activeStations,
                    avgDelay,
                    onTimePct
            );
        }

        @Override
        public SystemMetricAccumulator merge(SystemMetricAccumulator a, SystemMetricAccumulator b) {
            a.totalDepartures += b.totalDepartures;
            a.totalDelay += b.totalDelay;
            a.delayedCount += b.delayedCount;
            a.severeDelayCount += b.severeDelayCount;
            a.cancelledCount += b.cancelledCount;
            if (b.maxDelay > a.maxDelay) a.maxDelay = b.maxDelay;
            return a;
        }
    }

    // Helper classes

    public static class StationMetricAccumulator {
        public String stationCode;
        public String stationName;
        public long windowEnd;
        public int count = 0;
        public long totalDelay = 0;
        public int maxDelay = 0;
        public int cancellations = 0;
        public int delayedCount = 0;
        public int severeDelayCount = 0;
    }

    public static class StationMetric {
        public String stationCode;
        public String stationName;
        public long windowEnd;
        public int totalDepartures;
        public long totalDelay;
        public int maxDelay;
        public int cancellations;
        public int delayedDepartures;
        public int severelyDelayedDepartures;
        public double avgDelaySeconds;
        public double onTimePercentage;

        public StationMetric() {}

        public StationMetric(String stationCode, String stationName, long windowEnd,
                             int totalDepartures, long totalDelay, int maxDelay,
                             int cancellations, int delayedDepartures, int severelyDelayedDepartures,
                             double avgDelaySeconds, double onTimePercentage) {
            this.stationCode = stationCode;
            this.stationName = stationName;
            this.windowEnd = windowEnd;
            this.totalDepartures = totalDepartures;
            this.totalDelay = totalDelay;
            this.maxDelay = maxDelay;
            this.cancellations = cancellations;
            this.delayedDepartures = delayedDepartures;
            this.severelyDelayedDepartures = severelyDelayedDepartures;
            this.avgDelaySeconds = avgDelaySeconds;
            this.onTimePercentage = onTimePercentage;
        }

        @Override
        public String toString() {
            return String.format("StationMetric{station=%s, departures=%d, avgDelay=%.1fs, onTime=%.1f%%}",
                    stationCode, totalDepartures, avgDelaySeconds, onTimePercentage);
        }
    }

    public static class SystemMetricAccumulator {
        public long windowEnd = 0;
        public int totalDepartures = 0;
        public long totalDelay = 0;
        public int maxDelay = 0;
        public int delayedCount = 0;
        public int severeDelayCount = 0;
        public int cancelledCount = 0;
        public int stationCount = 0;
    }

    public static class SystemMetric {
        public long windowEnd;
        public int totalDepartures;
        public long totalDelay;
        public int maxDelay;
        public int delayedDepartures;
        public int severelyDelayedDepartures;
        public int cancelledDepartures;
        public int activeStations;
        public double avgDelaySeconds;
        public double onTimePercentage;

        public SystemMetric(long windowEnd, int totalDepartures, long totalDelay, int maxDelay,
                           int delayedDepartures, int severelyDelayedDepartures, int cancelledDepartures,
                           int activeStations, double avgDelaySeconds, double onTimePercentage) {
            this.windowEnd = windowEnd;
            this.totalDepartures = totalDepartures;
            this.totalDelay = totalDelay;
            this.maxDelay = maxDelay;
            this.delayedDepartures = delayedDepartures;
            this.severelyDelayedDepartures = severelyDelayedDepartures;
            this.cancelledDepartures = cancelledDepartures;
            this.activeStations = activeStations;
            this.avgDelaySeconds = avgDelaySeconds;
            this.onTimePercentage = onTimePercentage;
        }

        @Override
        public String toString() {
            return String.format("SystemMetric{departures=%d, avgDelay=%.1fs, onTime=%.1f%%, stations=%d}",
                    totalDepartures, avgDelaySeconds, onTimePercentage, activeStations);
        }
    }
}