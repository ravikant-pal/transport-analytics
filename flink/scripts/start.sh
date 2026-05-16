#!/bin/bash
# Complete startup script for NS Train Tracking System
# This script orchestrates everything from building to running

set -e

PROJECT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$PROJECT_DIR"

echo "=============================================="
echo "NS Train Tracking - Complete Startup"
echo "=============================================="

# ─────────────────────────────────────────────────────────────────────────
# Step 1: Start infrastructure services
# ─────────────────────────────────────────────────────────────────────────
echo ""
echo "[1/6] Starting infrastructure services (Kafka, PostgreSQL, Redis, Flink)..."
docker-compose up -d zookeeper kafka postgres redis flink-jobmanager flink-taskmanager

echo "Waiting for services to be ready..."
sleep 10

# Check if Kafka is ready
echo "Checking Kafka..."
until docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 >/dev/null 2>&1; do
    echo "  Waiting for Kafka..."
    sleep 2
done
echo "  Kafka is ready"

# Check PostgreSQL
echo "Checking PostgreSQL..."
until docker exec postgres pg_isready -U transport >/dev/null 2>&1; do
    echo "  Waiting for PostgreSQL..."
    sleep 2
done
echo "  PostgreSQL is ready"

# Check Redis
echo "Checking Redis..."
until docker exec redis redis-cli ping >/dev/null 2>&1; do
    echo "  Waiting for Redis..."
    sleep 2
done
echo "  Redis is ready"

# Initialize database schema
echo ""
echo "[2/6] Initializing PostgreSQL schema..."
docker exec -i postgres psql -U transport -d train_tracking < warehouse/ddl/flink_setup.sql
echo "  Schema initialized"

# ─────────────────────────────────────────────────────────────────────────
# Step 2: Build Flink JAR using Maven container
# ─────────────────────────────────────────────────────────────────────────
echo ""
echo "[3/6] Building Flink job JAR with Docker Maven..."
docker-compose up -d maven-builder
sleep 3

# Run Maven build
docker exec maven-builder sh -c "
    cd /app && \
    mvn clean package -DskipTests
"

# Check if build was successful
JAR_COUNT=$(docker exec maven-builder sh -c "ls /app/target/train-tracking-*.jar 2>/dev/null | wc -l")
if [ "$JAR_COUNT" -eq 0 ]; then
    echo "ERROR: Build failed - no JAR found"
    exit 1
fi

JAR_FILE=$(docker exec maven-builder sh -c "ls /app/target/train-tracking-*.jar")
echo "  Build successful: $JAR_FILE"

# Copy JAR to Flink
echo "  Copying JAR to Flink..."
docker cp "$JAR_FILE" flink-jobmanager:/opt/flink/usrlib/
echo "  JAR copied to Flink"

# ─────────────────────────────────────────────────────────────────────────
# Step 3: Start API producer (background)
# ─────────────────────────────────────────────────────────────────────────
echo ""
echo "[4/6] Starting Kafka producer..."
# The producer would run in background - for now just verify it exists
if [ -f "ingestion/kafka_producer.py" ]; then
    echo "  Producer script ready: ingestion/kafka_producer.py"
    echo "  To run manually: python ingestion/kafka_producer.py"
else
    echo "  WARNING: Producer script not found"
fi

# ─────────────────────────────────────────────────────────────────────────
# Step 4: Submit Flink job
# ─────────────────────────────────────────────────────────────────────────
echo ""
echo "[5/6] Submitting Flink job..."
docker exec flink-jobmanager flink run \
    -c com.ns.flink.TrainTrackingJob \
    /opt/flink/usrlib/train-tracking-1.0.0.jar \
    --kafka.bootstrap.servers kafka:29092 \
    --postgres.url jdbc:postgresql://postgres:5432/train_tracking \
    --postgres.user transport \
    --postgres.password transport123 \
    --redis.host redis \
    --checkpoint.interval 60 \
    --parallelism 2

# Give Flink time to start the job
sleep 5

# ─────────────────────────────────────────────────────────────────────────
# Step 5: Start REST API
# ─────────────────────────────────────────────────────────────────────────
echo ""
echo "[6/6] Starting REST API..."
docker-compose up -d api
sleep 3

# ─────────────────────────────────────────────────────────────────────────
# Summary
# ─────────────────────────────────────────────────────────────────────────
echo ""
echo "=============================================="
echo "System is now running!"
echo "=============================================="
echo ""
echo "Services:"
echo "  - Kafka UI:         http://localhost:8080"
echo "  - Flink UI:         http://localhost:8081"
echo "  - REST API:         http://localhost:8000"
echo "  - PostgreSQL:       localhost:5432"
echo "  - Redis:            localhost:6379"
echo ""
echo "API Endpoints:"
echo "  - GET /stations              - All stations"
echo "  - GET /stations/{code}       - Station status"
echo "  - GET /stations/{code}/departures - Departures"
echo "  - GET /delays               - Delayed trains"
echo "  - GET /alerts               - Recent alerts"
echo "  - GET /metrics              - Aggregated metrics"
echo "  - GET /health               - Health check"
echo ""
echo "Useful commands:"
echo "  docker-compose logs -f           # View all logs"
echo "  docker exec flink-jobmanager flink list  # List running jobs"
echo "  docker exec kafka kafka-console-producer --bootstrap-server localhost:9092 --topic ns-departures  # Produce test messages"
echo ""
echo "To stop: docker-compose down"
echo "=============================================="