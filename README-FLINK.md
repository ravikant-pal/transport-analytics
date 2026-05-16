# NS Train Tracking - Real-time Streaming Platform

A production-grade real-time train status tracking system using Apache Flink, Kafka, PostgreSQL, and Redis.

## Overview

This project implements a Lambda Architecture for processing Dutch train departure data from the NS Open Data API in real-time.

### Architecture

```
[NS Open Data API]
        |
        v
[Python Producer] → [Kafka Topics]
        |                    |
        v                    v
[Flink Streaming] → [PostgreSQL]
        |              [Redis Cache]
        v                    |
[Real-time Analytics] → [REST API]
                            |
                            v
                       [Dashboard]
```

## Features

- Real-time train departure tracking for 12 Dutch stations
- Apache Flink for stream processing with exactly-once semantics
- Kafka for event streaming with topic partitioning
- PostgreSQL for persistent storage with optimized indexes
- Redis for sub-millisecond cache lookups
- REST API for querying station data
- Real-time dashboard with station status grid
- Monitoring with Prometheus and Grafana
- Comprehensive testing (unit + integration)
- Production-ready deployment configurations

## Quick Start

### Prerequisites

- Docker 20.10+
- Docker Compose 1.29+
- 8GB RAM minimum

### Start Services

```bash
# Start all infrastructure
docker-compose up -d

# Wait for services to be ready
docker-compose ps
```

### Setup Database

```bash
# Initialize PostgreSQL schema
docker exec -i postgres psql -U transport -d train_tracking < warehouse/ddl/flink_setup.sql
```

### Build and Run

```bash
# Build Flink JAR
docker exec maven-builder sh -c "cd /app && mvn clean package -DskipTests"

# Copy JAR to Flink
docker cp $(docker exec maven-builder ls /app/target/train-tracking-*.jar | head -1) flink-jobmanager:/opt/flink/usrlib/

# Submit Flink job
docker exec flink-jobmanager flink run \
  -c com.ns.flink.TrainTrackingJob \
  /opt/flink/usrlib/train-tracking-1.0.0.jar \
  --kafka.bootstrap.servers kafka:29092 \
  --postgres.url jdbc:postgresql://postgres:5432/train_tracking \
  --postgres.user transport \
  --postgres.password transport123 \
  --redis.host redis
```

### Access Services

| Service | URL |
|---------|-----|
| Kafka UI | http://localhost:8080 |
| Flink UI | http://localhost:8081 |
| REST API | http://localhost:8000 |
| Dashboard | http://localhost:5000 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3001 |

## API Endpoints

```
GET /                      - Service info
GET /health                - Health check
GET /stations              - All stations with current status
GET /stations/{code}       - Station status
GET /stations/{code}/departures - Recent departures
GET /delays                - Delayed trains
GET /alerts                - Recent alerts
GET /metrics               - Aggregated metrics
```

## Project Structure

```
transport-analytics/
├── api/                    # REST API layer
│   ├── app.py              # FastAPI application
│   ├── services/           # Database & cache services
│   └── requirements.txt
├── dashboard/              # Monitoring dashboard
│   ├── app.py              # Flask dashboard
│   └── templates/          # HTML templates
├── dags/                   # Airflow DAGs
├── data/                   # Sample data
├── flink/                  # Apache Flink jobs
│   ├── jobs/               # Flink application
│   │   ├── src/main/java/
│   │   │   └── com/ns/flink/
│   │   │       ├── source/    # Kafka consumers
│   │   │       ├── process/   # Stream processing
│   │   │       ├── sink/      # Output connectors
│   │   │       └── model/     # Data models
│   │   └── pom.xml          # Maven build
│   ├── docker/              # Docker configs
│   └── scripts/             # Build/run scripts
├── ingestion/              # Data ingestion
│   └── kafka_producer.py   # NS API producer
├── monitoring/             # Prometheus/Grafana
│   ├── prometheus.yml
│   └── dashboards/
├── processing/             # PySpark jobs
├── quality/                # Data quality checks
├── tests/                  # Test suite
├── warehouse/              # SQL schemas
└── docs/                   # Documentation
```

## Configuration

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| POSTGRES_HOST | localhost | PostgreSQL host |
| POSTGRES_PORT | 5432 | PostgreSQL port |
| POSTGRES_DB | train_tracking | Database name |
| POSTGRES_USER | transport | Database user |
| POSTGRES_PASSWORD | transport123 | Database password |
| REDIS_HOST | localhost | Redis host |
| REDIS_PORT | 6379 | Redis port |
| KAFKA_BOOTSTRAP_SERVERS | localhost:9092 | Kafka servers |

## Fault Tolerance

- **Exactly-once semantics** with Flink checkpoints
- **State backend** using filesystem with local storage
- **Restart strategy** - failure rate based (3 failures per 5 min)
- **Kafka offset commit** on checkpoints

## Performance

- **Parallelism**: Configurable (default: 2)
- **Checkpoint interval**: 60 seconds
- **Kafka partitions**: 4 (configurable)
- **Redis TTL**: 300 seconds

## Monitoring

- Flink UI for job monitoring
- Prometheus metrics export
- Grafana dashboards
- Structured logging with Log4j

## Testing

```bash
# Run unit tests
pytest tests/ -v

# Run integration tests
pytest tests/integration_test.py -v -m slow

# Quick smoke test
python tests/integration_test.py
```

## Production Deployment

See [docs/deployment.md](docs/deployment.md) for production deployment instructions.

Use `docker-compose.prod.yml` for production with:
- Resource limits
- Optimized memory settings
- Retention policies
- Monitoring enabled

## Documentation

- [Architecture Overview](docs/architecture.md)
- [Deployment Guide](docs/deployment.md)
- [Performance Tuning](docs/performance-tuning.md)
- [API Documentation](docs/api.md)

## Technology Stack

| Component | Technology | Version |
|-----------|------------|---------|
| Stream Processing | Apache Flink | 1.17.2 |
| Event Streaming | Apache Kafka | 7.4.0 |
| Database | PostgreSQL | 15 |
| Cache | Redis | 7 |
| REST API | FastAPI | 0.104.1 |
| Dashboard | Flask | 2.3.x |
| Build | Maven | 3.9 |
| Container | Docker | 20.10+ |

## License

MIT License

## Contributing

Contributions welcome! Please read the contributing guidelines first.