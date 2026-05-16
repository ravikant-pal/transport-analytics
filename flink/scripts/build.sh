#!/bin/bash
# Build Flink JAR using Docker Maven container
# Usage: docker exec -it maven-builder /bin/bash -c "cd /app && mvn clean package -DskipTests"

set -e

PROJECT_DIR="flink/jobs"
TARGET_DIR="$PROJECT_DIR/target"

echo "============================================"
echo "Building Flink JAR using Docker Maven"
echo "============================================"

# Check if maven-builder container is running
if ! docker ps --format '{{.Names}}' | grep -q "maven-builder"; then
    echo "Starting maven-builder container..."
    docker-compose up -d maven-builder
    sleep 5
fi

# Run Maven build inside the container
echo "Running Maven build..."
docker exec maven-builder sh -c "
    cd /app && \
    mvn clean package -DskipTests && \
    ls -la target/*.jar
"

# Copy the built JAR to the correct location for Flink
JAR_FILE=$(docker exec maven-builder sh -c "ls /app/target/train-tracking-*.jar 2>/dev/null | head -1")

if [ -n "$JAR_FILE" ]; then
    echo "Build successful: $JAR_FILE"
    echo ""
    echo "To submit the job to Flink, run:"
    echo "  docker cp maven-builder:$JAR_FILE flink-jobmanager:/opt/flink/usrlib/"
    echo "  docker exec flink-jobmanager flink run -c com.ns.flink.TrainTrackingJob /opt/flink/usrlib/train-tracking-*.jar"
else
    echo "Build failed - no JAR found"
    exit 1
fi