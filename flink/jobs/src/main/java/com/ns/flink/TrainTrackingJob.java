package com.ns.flink;

import com.ns.flink.model.EnrichedDeparture;
import com.ns.flink.model.TrainDeparture;
import com.ns.flink.process.AlertGenerationFunction;
import com.ns.flink.process.EnrichmentFunction;
import com.ns.flink.process.StationStateAggregator;
import com.ns.flink.process.WindowedAnalyticsFunction.StationMetric;
import com.ns.flink.process.WindowedAnalyticsFunction.SystemMetric;
import com.ns.flink.sink.KafkaAlertSink;
import com.ns.flink.sink.KafkaEnrichedSink;
import com.ns.flink.sink.MetricsPostgresSink;
import com.ns.flink.sink.PostgresDepartureSink;
import com.ns.flink.sink.RedisCacheSink;
import com.ns.flink.source.KafkaDepartureSource;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Main Flink job for real-time train tracking with:
 * - Fault tolerance with exactly-once checkpointing
 * - State management for station-level statistics
 * - Real-time windowed analytics
 * - Multiple output sinks (Kafka, PostgreSQL, Redis)
 *
 * Configuration parameters:
 *   --kafka.bootstrap.servers  Kafka broker address (default: localhost:9092)
 *   --postgres.url            PostgreSQL JDBC URL
 *   --postgres.user           PostgreSQL username
 *   --postgres.password       PostgreSQL password
 *   --redis.host              Redis host (default: localhost)
 *   --redis.port              Redis port (default: 6379)
 *   --checkpoint.interval     Checkpoint interval in seconds (default: 60)
 *   --parallelism            Task parallelism (default: 2)
 */
public class TrainTrackingJob {

    private static final Logger LOG = LoggerFactory.getLogger(TrainTrackingJob.class);

    public static void main(String[] args) throws Exception {
        // Parse command line arguments
        final ParameterTool params = ParameterTool.fromArgs(args);

        // Configuration with defaults
        String kafkaBootstrapServers = params.get("kafka.bootstrap.servers", "localhost:9092");
        String postgresUrl = params.get("postgres.url", "jdbc:postgresql://localhost:5432/train_tracking");
        String postgresUser = params.get("postgres.user", "transport");
        String postgresPassword = params.get("postgres.password", "transport123");
        String redisHost = params.get("redis.host", "localhost");
        int redisPort = params.getInt("redis.port", 6379);
        long checkpointInterval = params.getLong("checkpoint.interval", 60) * 1000;
        int parallelism = params.getInt("parallelism", 2);

        LOG.info("===========================================");
        LOG.info("NS Train Tracking - Flink Job Starting");
        LOG.info("===========================================");
        LOG.info("Kafka: {}", kafkaBootstrapServers);
        LOG.info("PostgreSQL: {}", postgresUrl);
        LOG.info("Redis: {}:{}", redisHost, redisPort);
        LOG.info("Checkpoint Interval: {}s", checkpointInterval / 1000);
        LOG.info("Parallelism: {}", parallelism);
        LOG.info("===========================================");

        // ─────────────────────────────────────────────────────────────────────────
        // Setup Stream Execution Environment with Checkpointing
        // ─────────────────────────────────────────────────────────────────────────
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Enable checkpointing for fault tolerance
        env.enableCheckpointing(checkpointInterval, CheckpointingMode.EXACTLY_ONCE);

        // Checkpoint configuration
        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setMinPauseBetweenCheckpoints(30000); // 30s minimum between checkpoints
        checkpointConfig.setCheckpointTimeout(600000); // 10 minutes timeout
        checkpointConfig.setMaxConcurrentCheckpoints(1);
        checkpointConfig.setTolerableCheckpointFailureNumber(3);
        checkpointConfig.setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // State backend configuration
        env.getCheckpointConfig().setStateBackend(
                new org.apache.flink.runtime.state.filesystem.FsStateBackend("file:///tmp/flink/checkpoints"));

        // Set checkpoint storage for exactly-once semantics
        env.getConfig().set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, "file:///tmp/flink/checkpoints");
        env.getConfig().set(CheckpointingOptions.ENABLE_UNALIGNED, false);

        // Restart strategy - failure rate based
        env.setRestartStrategy(RestartStrategies.failureRateRestart(
                3, // max failures per time interval
                Time.minutes(5), // time interval
                Time.seconds(10) // delay between retries
        ));

        // Configure parallelism
        env.setParallelism(parallelism);

        // ─────────────────────────────────────────────────────────────────────────
        // Step 1: Create Kafka source with exactly-once semantics
        // ─────────────────────────────────────────────────────────────────────────
        DataStream<String> rawKafkaStream = env.addSource(
                KafkaDepartureSource.create(kafkaBootstrapServers),
                "Kafka Source - Train Departures"
        ).name("Kafka Source");

        // Deserialize JSON to TrainDeparture objects
        DataStream<TrainDeparture> departuresStream = rawKafkaStream
                .map(json -> com.ns.flink.util.JsonDeserializer.fromJson(json))
                .name("JSON Deserializer")
                .uid("deserializer");

        // ─────────────────────────────────────────────────────────────────────────
        // Step 2: Enrich with station metadata
        // ─────────────────────────────────────────────────────────────────────────
        DataStream<EnrichedDeparture> enrichedStream = departuresStream
                .process(new EnrichmentFunction())
                .name("Station Metadata Enrichment")
                .uid("enrichment");

        // ─────────────────────────────────────────────────────────────────────────
        // Step 3: State management - Track station statistics
        // ─────────────────────────────────────────────────────────────────────────
        DataStream<EnrichedDeparture> statefulEnrichedStream = enrichedStream
                .keyBy(EnrichedDeparture::getStationCode)
                .process(new StationStateAggregator())
                .name("Station State Aggregator")
                .uid("station-aggregator");

        // ─────────────────────────────────────────────────────────────────────────
        // Step 3a: Write to PostgreSQL (persistence)
        // ─────────────────────────────────────────────────────────────────────────
        statefulEnrichedStream
                .addSink(new PostgresDepartureSink(postgresUrl, postgresUser, postgresPassword))
                .name("PostgreSQL Sink")
                .uid("sink-postgres");

        // ─────────────────────────────────────────────────────────────────────────
        // Step 3b: Cache in Redis (fast lookups)
        // ─────────────────────────────────────────────────────────────────────────
        statefulEnrichedStream
                .addSink(new RedisCacheSink(redisHost, redisPort))
                .name("Redis Cache Sink")
                .uid("sink-redis");

        // ─────────────────────────────────────────────────────────────────────────
        // Step 3c: Write enriched data to Kafka (for downstream consumers)
        // ─────────────────────────────────────────────────────────────────────────
        statefulEnrichedStream
                .addSink(KafkaEnrichedSink.create(kafkaBootstrapServers))
                .name("Kafka Enriched Sink")
                .uid("sink-kafka-enriched");

        // ─────────────────────────────────────────────────────────────────────────
        // Step 4: Generate alerts for delays/cancellations
        // ─────────────────────────────────────────────────────────────────────────
        DataStream<java.util.Map<String, Object>> alertsStream = statefulEnrichedStream
                .process(new AlertGenerationFunction())
                .name("Alert Generation")
                .uid("alert-generator");

        alertsStream
                .addSink(KafkaAlertSink.create(kafkaBootstrapServers))
                .name("Kafka Alert Sink")
                .uid("sink-kafka-alerts");

        // ─────────────────────────────────────────────────────────────────────────
        // Step 5: Real-time Analytics - Windowed Aggregations
        // ─────────────────────────────────────────────────────────────────────────
        LOG.info("Setting up windowed analytics...");

        // Station-level hourly metrics
        DataStream<StationMetric> stationMetrics = statefulEnrichedStream
                .keyBy(EnrichedDeparture::getStationCode)
                .window(org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows.of(Duration.ofHours(1)))
                .aggregate(new WindowedAnalyticsFunction.StationMetricAggregator())
                .name("Station Hourly Metrics")
                .uid("station-metrics");

        // Write station metrics to PostgreSQL
        stationMetrics.addSink(new MetricsPostgresSink(postgresUrl, postgresUser, postgresPassword))
                .name("Station Metrics Sink")
                .uid("sink-station-metrics");

        // System-wide metrics (all stations combined)
        DataStream<SystemMetric> systemMetrics = statefulEnrichedStream
                .windowAll(org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows.of(Duration.ofHours(1)))
                .aggregate(new WindowedAnalyticsFunction.SystemMetricAggregator())
                .name("System-wide Metrics")
                .uid("system-metrics");

        // Print metrics to console for monitoring
        stationMetrics.print().name("Station Metrics Output");
        systemMetrics.print().name("System Metrics Output");

        // ─────────────────────────────────────────────────────────────────────────
        // Execute the job
        // ─────────────────────────────────────────────────────────────────────────
        LOG.info("Starting Flink job execution...");
        LOG.info("Flink UI available at: http://localhost:8081");

        env.execute("NS Train Tracking - Real-time Stream Processing");
    }
}