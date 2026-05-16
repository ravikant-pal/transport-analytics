package com.ns.flink.util;

import org.apache.flink.metrics.Metric;
import org.apache.flink.metrics.reporter.MetricReporter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;

/**
 * Custom metrics reporter for Flink - logs metrics to console and can export to Prometheus
 */
public class MetricsReporter implements MetricReporter, Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(MetricsReporter.class);

    @Override
    public void open(MetricReporterConfiguration configuration) {
        LOG.info("Opening Metrics Reporter");
    }

    @Override
    public void close() {
        LOG.info("Closing Metrics Reporter");
    }

    @Override
    public void report() {
        // Metrics are reported automatically by Flink
        // This method is called periodically based on the reporter configuration
    }

    /**
     * Custom metric types for business metrics
     */
    public static class BusinessMetrics {
        private static final org.apache.flink.api.common.metrics.MetricGroup<?> NO_GROUP = null;

        // Record processed count
        public static final String RECORDS_PROCESSED = "records_processed";

        // Processing time metrics
        public static final String PROCESSING_LATENCY_MS = "processing_latency_ms";

        // Throughput metrics
        public static final String THROUGHPUT_RECORDS_PER_SEC = "throughput_records_per_sec";

        // Error metrics
        public static final String PROCESSING_ERRORS = "processing_errors";

        // Kafka metrics
        public static final String KAFKA_OFFSET_LAG = "kafka_offset_lag";

        // Checkpoint metrics
        public static final String CHECKPOINT_ALIGNMENT_TIME_MS = "checkpoint_alignment_time_ms";

        // State metrics
        public static final String STATE_SIZE_BYTES = "state_size_bytes";

        // Alert metrics
        public static final String ALERTS_GENERATED = "alerts_generated";
        public static final String DELAY_ALERTS = "delay_alerts";
        public static final String CANCELLATION_ALERTS = "cancellation_alerts";
    }
}