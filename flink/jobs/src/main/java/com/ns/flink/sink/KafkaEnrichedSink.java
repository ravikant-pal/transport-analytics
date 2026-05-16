package com.ns.flink.sink;

import com.ns.flink.model.EnrichedDeparture;
import com.ns.flink.util.JsonDeserializer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.streaming.connectors.kafka.KafkaSerializationSchema;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;

/**
 * Sink that writes enriched departures to Kafka
 */
public class KafkaEnrichedSink {

    public static FlinkKafkaProducer<EnrichedDeparture> create(String kafkaBootstrapServers) {
        Properties props = new Properties();
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrapServers);
        props.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        props.setProperty(ProducerConfig.RETRIES_CONFIG, "3");
        props.setProperty(ProducerConfig.BATCH_SIZE_CONFIG, "16384");
        props.setProperty(ProducerConfig.LINGER_MS_CONFIG, "10");
        props.setProperty(ProducerConfig.BUFFER_MEMORY_CONFIG, "33554432");
        props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");

        return new FlinkKafkaProducer<>(
                "ns-departures-enriched",
                new EnrichedDepartureSerializer(),
                props,
                FlinkKafkaProducer.Semantic.EXACTLY_ONCE
        );
    }

    public static class EnrichedDepartureSerializer implements KafkaSerializationSchema<EnrichedDeparture> {
        @Override
        public ProducerRecord<byte[], byte[]> serialize(EnrichedDeparture element, Long timestamp) {
            String json = JsonDeserializer.toJson(element);
            return new ProducerRecord<>("ns-departures-enriched", json.getBytes());
        }
    }
}