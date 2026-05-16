package com.ns.flink.source;

import com.ns.flink.model.TrainDeparture;
import com.ns.flink.util.JsonDeserializer;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.config.OffsetCommitMode;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaDeserializationSchema;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.nio.charset.StandardCharsets;
import java.util.Properties;

/**
 * Kafka source for train departure events
 */
public class KafkaDepartureSource {

    public static FlinkKafkaConsumer<TrainDeparture> create(String kafkaBootstrapServers) {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", kafkaBootstrapServers);
        props.setProperty("group.id", "flink-train-tracking");
        props.setProperty("auto.offset.reset", "earliest");
        props.setProperty("enable.auto.commit", "false");
        props.setProperty("max.poll.records", "100");

        FlinkKafkaConsumer<TrainDeparture> consumer = new FlinkKafkaConsumer<>(
                "ns-departures",
                new TrainDepartureDeserializer(),
                props
        );

        consumer.setStartFromLatest();
        consumer.setCommitOffsetsOnCheckpoints(true);
        consumer.setEnableIdempotent(false);
        consumer.setPartitionDiscoveryIntervalMs(5000);

        return consumer;
    }

    /**
     * Custom deserializer for Kafka messages
     */
    public static class TrainDepartureDeserializer implements KafkaDeserializationSchema<TrainDeparture> {

        @Override
        public TrainDeparture deserialize(ConsumerRecord<byte[], byte[]> record) throws Exception {
            String json = new String(record.value(), StandardCharsets.UTF_8);
            return JsonDeserializer.fromJson(json);
        }

        @Override
        public TypeInformation<TrainDeparture> getProducedType() {
            return TypeInformation.of(TrainDeparture.class);
        }

        @Override
        public boolean isEndOfStream(TrainDeparture nextElement) {
            return false;
        }
    }
}