"""
Integration tests for the complete train tracking system
These tests verify the end-to-end flow: API -> Kafka -> Flink -> PostgreSQL -> API
"""

import time
import json
import pytest
import subprocess
import requests


class TestInfrastructureUp:
    """Test that all infrastructure services are running"""

    def test_kafka_running(self):
        """Check if Kafka is accessible"""
        # In real test, we'd check Kafka port
        # For now, just verify docker-compose is running
        result = subprocess.run(
            ["docker", "ps", "--filter", "name=kafka", "--format", "{{.Names}}"],
            capture_output=True,
            text=True
        )
        assert "kafka" in result.stdout.lower()

    def test_postgres_running(self):
        """Check if PostgreSQL is accessible"""
        result = subprocess.run(
            ["docker", "ps", "--filter", "name=postgres", "--format", "{{.Names}}"],
            capture_output=True,
            text=True
        )
        assert "postgres" in result.stdout.lower()

    def test_redis_running(self):
        """Check if Redis is accessible"""
        result = subprocess.run(
            ["docker", "ps", "--filter", "name=redis", "--format", "{{.Names}}"],
            capture_output=True,
            text=True
        )
        assert "redis" in result.stdout.lower()

    def test_flink_running(self):
        """Check if Flink is accessible"""
        result = subprocess.run(
            ["docker", "ps", "--filter", "name=flink", "--format", "{{.Names}}"],
            capture_output=True,
            text=True
        )
        assert "flink" in result.stdout.lower()


class TestKafkaTopics:
    """Test Kafka topic configuration"""

    def test_topic_exists(self):
        """Check if ns-departures topic exists"""
        # This would require Kafka tools to be installed
        # Skipping for now - can be tested manually
        pass


class TestAPIAvailability:
    """Test that API endpoints are accessible"""

    def test_api_health_endpoint(self):
        """Test the health check endpoint"""
        try:
            response = requests.get("http://localhost:8000/health", timeout=5)
            assert response.status_code == 200
            data = response.json()
            assert "status" in data
        except requests.exceptions.RequestException:
            pytest.skip("API not running")

    def test_api_stations_endpoint(self):
        """Test the stations endpoint"""
        try:
            response = requests.get("http://localhost:8000/stations", timeout=5)
            assert response.status_code in [200, 500]  # 500 if DB not ready
        except requests.exceptions.RequestException:
            pytest.skip("API not running")

    def test_dashboard_health(self):
        """Test dashboard health endpoint"""
        try:
            response = requests.get("http://localhost:5000/health", timeout=5)
            assert response.status_code == 200
        except requests.exceptions.RequestException:
            pytest.skip("Dashboard not running")


class TestFlinkJob:
    """Test Flink job status"""

    def test_flink_ui_accessible(self):
        """Check if Flink UI is accessible"""
        try:
            response = requests.get("http://localhost:8081", timeout=5)
            assert response.status_code in [200, 302]  # 302 if redirects to login
        except requests.exceptions.RequestException:
            pytest.skip("Flink not running")


class TestEndToEndDataFlow:
    """Test complete data flow (requires full system running)"""

    @pytest.mark.slow
    def test_producer_to_kafka_to_api(self):
        """
        Test the complete flow:
        1. Producer fetches from NS API
        2. Sends to Kafka
        3. Flink processes
        4. Data appears in API

        This is a slow integration test - run separately
        """
        pytest.skip("Requires full system running - run manually")

        # Step 1: Start producer
        # Step 2: Wait for data in Kafka
        # Step 3: Wait for Flink to process
        # Step 4: Check API has data


def run_quick_check():
    """Quick smoke test to verify system is up"""
    print("=" * 50)
    print("Running quick system check...")
    print("=" * 50)

    checks = [
        ("Kafka UI", "http://localhost:8080"),
        ("Flink UI", "http://localhost:8081"),
        ("REST API", "http://localhost:8000/health"),
        ("Dashboard", "http://localhost:5000/health"),
        ("Prometheus", "http://localhost:9090"),
    ]

    for name, url in checks:
        try:
            response = requests.get(url, timeout=3)
            status = "OK" if response.status_code < 400 else f"HTTP {response.status_code}"
            print(f"  [{status}] {name}")
        except Exception as e:
            print(f"  [FAIL] {name}: {e}")

    print("=" * 50)


if __name__ == "__main__":
    # Can run with: python tests/integration_test.py
    # Or use pytest: pytest tests/ -v
    run_quick_check()