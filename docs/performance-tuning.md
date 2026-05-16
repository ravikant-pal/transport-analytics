# Performance Tuning Guide

## Overview

This guide covers performance optimization strategies for the NS Train Tracking system.

## 1. Flink Configuration

### Parallelism Settings

Default configuration in docker-compose:
```yaml
taskmanager:
  environment:
    FLINK_PROPERTIES: |
      taskmanager.numberOfTaskSlots: 4
      parallelism.default: 2
```

### Tuning Guidelines

| Metric | Development | Production |
|--------|-------------|------------|
| Task Slots | 4 | 8-16 |
| Parallelism | 2 | 4-8 |
| Checkpoint Interval | 60s | 30s |

### Memory Settings

For Flink containers:
```yaml
FLINK_ENV_JAVA_OPTS: >
  -Xms512m -Xmx2048m
  -Dfile.encoding=UTF-8
```

### Network Buffer Optimization

Increase network buffers for high throughput:
```yaml
taskmanager:
  environment:
    FLINK_PROPERTIES: |
      taskmanager.memory.network.fraction: 0.2
      taskmanager.network.buffer.num: 2048
```

## 2. Kafka Configuration

### Producer Optimization

The producer is already configured with:
- `acks=all` - Wait for all replicas
- `retries=3` - Retry on failure
- `batch.size=16384` - Batch size
- `linger.ms=10` - Wait for batching

### Topic Configuration

```bash
# Create optimized topic
kafka-topics --create \
  --topic ns-departures \
  --partitions 4 \
  --replication-factor 1 \
  --config retention.ms=86400000 \
  --config cleanup.policy=delete \
  --config min.insync.replicas=1
```

## 3. PostgreSQL Configuration

### Connection Pooling

The API uses direct connections. For production, use connection pooling:
- PgBouncer for connection pooling
- Recommended pool size: 20-50 connections

### Index Optimization

Already implemented indexes:
```sql
CREATE INDEX idx_departures_station_time ON departures(station_code, processing_timestamp DESC);
CREATE INDEX idx_departures_delayed ON departures(is_delayed) WHERE is_delayed = TRUE;
```

### Query Performance

Use materialized views for frequent queries:
```sql
REFRESH MATERIALIZED VIEW CONCURRENTLY station_daily_summary;
```

## 4. Redis Configuration

### Memory Management

Default TTL for station data: 300 seconds (5 minutes)

To optimize:
- Monitor memory usage: `redis-cli INFO memory`
- Set max memory: `redis-server --maxmemory 256mb`
- Use LRU eviction: `redis-server --maxmemory-policy allkeys-lru`

## 5. Monitoring Performance

### Key Metrics to Watch

**Flink Metrics:**
- `recordsProcessedPerSecond` - Processing throughput
- `latency` - End-to-end latency
- `checkpointSize` - State size
- `numRestarts` - Job restarts

**Kafka Metrics:**
- `consumer-lag` - How far behind consumer is
- `under-replicated-partitions` - Data durability

**PostgreSQL:**
- `connections` - Active connections
- `query-time` - Slow queries

### Performance Testing

Run load tests:
```bash
# Generate test load
python tests/load_test.py --messages 10000 --threads 10
```

## 6. Scaling Guidelines

### Horizontal Scaling

1. **Add more Flink Task Managers**
   ```yaml
   flink-taskmanager:
     deploy:
       replicas: 4  # Add more instances
   ```

2. **Increase Kafka partitions**
   - More partitions = more parallelism
   - Requires key changes

3. **Add read replicas for PostgreSQL**

### Vertical Scaling

1. Increase container resources
2. Use larger instance types
3. Increase memory for JVM

## 7. Quick Performance Checklist

- [ ] Set appropriate parallelism (2-4x CPU cores)
- [ ] Enable checkpointing for exactly-once
- [ ] Use Kafka producer batching
- [ ] Add PostgreSQL indexes for frequent queries
- [ ] Set Redis TTL to prevent memory bloat
- [ ] Monitor consumer lag
- [ ] Review slow queries
- [ ] Use connection pooling for API

## 8. Troubleshooting Performance Issues

### High Latency

1. Check Flink processing time
2. Check Kafka consumer lag
3. Check database query time
4. Check network latency

### Memory Issues

1. Reduce parallelism
2. Increase task manager memory
3. Optimize state size
4. Use incremental checkpoints

### Throughput Issues

1. Increase parallelism
2. Add more partitions
3. Batch more data
4. Use async I/O