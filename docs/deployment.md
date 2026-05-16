# Deployment Guide

## NS Train Tracking System - Production Deployment

### Prerequisites

- Docker 20.10+
- Docker Compose 1.29+
- 16GB RAM minimum (32GB recommended)
- 50GB disk space

### Quick Start (Development)

```bash
# Clone and navigate to project
cd transport-analytics

# Start all services
docker-compose up -d

# Check status
docker-compose ps
```

### Production Deployment

#### 1. Environment Setup

```bash
# Copy production environment file
cp .env.prod .env

# Update with your values
nano .env
```

#### 2. Build Flink Job

```bash
# Build using Maven container
docker exec maven-builder sh -c "cd /app && mvn clean package -DskipTests"

# Copy JAR to Flink
docker cp maven-builder:/app/target/train-tracking-*.jar flink-jobmanager:/opt/flink/usrlib/
```

#### 3. Start Production Stack

```bash
# Use production compose file
docker-compose -f docker-compose.prod.yml up -d
```

#### 4. Initialize Database

```bash
docker exec -i postgres psql -U transport -d train_tracking < warehouse/ddl/flink_setup.sql
docker exec -i postgres psql -U transport -d train_tracking < warehouse/ddl/storage_strategy.sql
```

#### 5. Submit Flink Job

```bash
docker exec flink-jobmanager flink run \
  -c com.ns.flink.TrainTrackingJob \
  /opt/flink/usrlib/train-tracking-1.0.0.jar \
  --kafka.bootstrap.servers kafka:29092 \
  --postgres.url jdbc:postgresql://postgres:5432/train_tracking \
  --postgres.user transport \
  --postgres.password $POSTGRES_PASSWORD \
  --redis.host redis \
  --checkpoint.interval 60 \
  --parallelism 4
```

#### 6. Start Producer

```bash
# Run producer
docker run -d \
  --name ns-producer \
  --network transport-analytics_default \
  -v $(pwd)/ingestion:/app \
  -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
  -e NS_API_KEY=$NS_API_KEY \
  python:3.11-slim \
  sh -c "pip install kafka-python requests python-dateutil && python /app/kafka_producer.py"
```

### Service URLs (Development)

| Service | URL |
|---------|-----|
| Kafka UI | http://localhost:8080 |
| Flink UI | http://localhost:8081 |
| REST API | http://localhost:8000 |
| Dashboard | http://localhost:5000 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3001 |

### Health Checks

```bash
# Check all services
curl http://localhost:8000/health
curl http://localhost:5000/health

# Check Flink job
docker exec flink-jobmanager flink list

# Check Kafka topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Backup and Recovery

#### Backup PostgreSQL

```bash
docker exec postgres pg_dump -U transport train_tracking > backup_$(date +%Y%m%d).sql
```

#### Restore PostgreSQL

```bash
docker exec -i postgres psql -U transport train_tracking < backup_20250115.sql
```

#### Backup Flink Checkpoints

```bash
docker cp flink-jobmanager:/tmp/flink/checkpoints ./flink-checkpoints-backup
```

### Monitoring

#### View Logs

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f flink-jobmanager
docker-compose logs -f kafka
```

#### Prometheus Metrics

Access Prometheus at http://localhost:9090

Key metrics:
- `flink_taskmanager_job_task_numRecordsOut` - Throughput
- `flink_taskmanager_job_task_latency` - Latency
- `flink_taskmanager_job_checkpointing_numSuccessful` - Checkpoints

#### Grafana Dashboards

Access Grafana at http://localhost:3001

Default credentials: admin / (from GRAFANA_PASSWORD env)

### Scaling

#### Add More Flink Task Managers

```yaml
# docker-compose.prod.yml
flink-taskmanager:
  deploy:
    replicas: 4  # Increase from 2 to 4
```

#### Increase Kafka Partitions

```bash
docker exec kafka kafka-topics \
  --alter \
  --topic ns-departures \
  --partitions 12 \
  --bootstrap-server localhost:9092
```

### Troubleshooting

#### Job Not Starting

```bash
# Check Flink logs
docker logs flink-jobmanager

# Check jobmanager stdout
docker exec flink-jobmanager cat /opt/flink/log/flink-*-jobmanager-*.log
```

#### Kafka Consumer Lag

```bash
# Check consumer groups
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group flink-train-tracking \
  --describe
```

#### PostgreSQL Connection Issues

```bash
# Test connection
docker exec postgres psql -U transport -d train_tracking -c "SELECT 1"
```

### Maintenance

#### Clean Old Data

```bash
# Run cleanup function
docker exec postgres psql -U transport -d train_tracking -c "SELECT cleanup_old_data();"
```

#### Restart Flink Job

```bash
# Cancel current job
docker exec flink-jobmanager flink cancel <job-id>

# Restart job
docker exec flink-jobmanager flink run -c com.ns.flink.TrainTrackingJob /opt/flink/usrlib/train-tracking-*.jar
```

#### Update Flink Job

```bash
# Cancel old job
docker exec flink-jobmanager flink cancel <job-id>

# Build new JAR
docker exec maven-builder sh -c "cd /app && mvn clean package -DskipTests"

# Copy new JAR
docker cp maven-builder:/app/target/train-tracking-*.jar flink-jobmanager:/opt/flink/usrlib/

# Submit new job
docker exec flink-jobmanager flink run -c com.ns.flink.TrainTrackingJob /opt/flink/usrlib/train-tracking-*.jar
```

### Security

1. Change all default passwords
2. Enable SSL/TLS for Kafka
3. Use secrets management (Docker secrets, HashiCorp Vault)
4. Enable PostgreSQL SSL
5. Configure Redis password
6. Use network segmentation

### Performance Tuning

See [performance-tuning.md](performance-tuning.md) for detailed optimization guide.

### Cleanup

```bash
# Stop all services
docker-compose down

# Remove volumes (WARNING: deletes all data)
docker-compose down -v

# Remove images
docker-compose down --rmi all
```