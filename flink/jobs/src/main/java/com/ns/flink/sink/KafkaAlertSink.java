package com.ns.flink.sink;

import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.streaming.connectors.kafka.KafkaSerializationSchema;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Map;
import java.util.Properties;

/**
 * Kafka sink for alert events
 */
public class KafkaAlertSink {

    public static FlinkKafkaProducer<Map<String, Object>> create(String kafkaBootstrapServers) {
        Properties props = new Properties();
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrapServers);
        props.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");

        return new FlinkKafkaProducer<>(
                "ns-alerts",
                new AlertSerializer(),
                props,
                FlinkKafkaProducer.Semantic.EXACTLY_ONCE
        );
    }

    public static class AlertSerializer implements KafkaSerializationSchema<Map<String, Object>> {
        @Override
        public ProducerRecord<byte[], byte[]> serialize(Map<String, Object> element, Long timestamp) {
            String key = element.get("station_code") + ":" + element.get("alert_type");
            String value = element.toString();
            return new ProducerRecord<>("ns-alerts", key, value.getBytes());
        }
    }
}