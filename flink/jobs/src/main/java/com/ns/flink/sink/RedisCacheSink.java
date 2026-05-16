package com.ns.flink.sink;

import com.ns.flink.model.EnrichedDeparture;
import com.ns.flink.util.JsonDeserializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;

/**
 * Redis sink for caching latest departures per station
 * Key pattern: "station:{stationCode}:latest"
 * Value: JSON serialized EnrichedDeparture
 */
public class RedisCacheSink extends RichSinkFunction<EnrichedDeparture> {

    private static final Logger LOG = LoggerFactory.getLogger(RedisCacheSink.class);

    private final String redisHost;
    private final int redisPort;
    private transient Jedis jedis;

    public RedisCacheSink(String redisHost, int redisPort) {
        this.redisHost = redisHost;
        this.redisPort = redisPort;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        jedis = new Jedis(redisHost, redisPort);
        jedis.ping();
        LOG.info("Redis connection established to {}:{}", redisHost, redisPort);
    }

    @Override
    public void invoke(EnrichedDeparture departure, Context context) {
        try {
            String key = "station:" + departure.getStationCode() + ":latest";
            String value = JsonDeserializer.toJson(departure);

            // Store with 5-minute TTL (expire old data automatically)
            jedis.setex(key, 300, value);

            // Also store a global list of active stations
            jedis.sadd("active_stations", departure.getStationCode());
            jedis.expire("active_stations", 300);

        } catch (Exception e) {
            LOG.error("Failed to cache departure in Redis: {}", departure, e);
        }
    }

    @Override
    public void close() throws Exception {
        super.close();
        if (jedis != null) jedis.close();
        LOG.info("Redis connection closed");
    }
}