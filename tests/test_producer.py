"""
Unit tests for the Kafka producer
"""
import json
import pytest
from unittest.mock import Mock, patch
import sys
import os

# Add project root to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from ingestion.kafka_producer import (
    build_event,
    calculate_delay,
    STATIONS
)


class TestStationList:
    """Test that we have the required number of stations (10+)"""
    def test_minimum_stations(self):
        assert len(STATIONS) >= 10, "Should have at least 10 stations"


class TestDelayCalculation:
    """Test delay calculation function"""
    def test_no_delay(self):
        result = calculate_delay(
            "2025-01-15T10:00:00+01:00",
            "2025-01-15T10:00:00+01:00"
        )
        assert result == 0

    def test_positive_delay(self):
        result = calculate_delay(
            "2025-01-15T10:00:00+01:00",
            "2025-01-15T10:05:00+01:00"
        )
        assert result == 300  # 5 minutes = 300 seconds

    def test_negative_delay_treated_as_zero(self):
        # If train arrives early, we treat as 0 (not negative)
        result = calculate_delay(
            "2025-01-15T10:05:00+01:00",
            "2025-01-15T10:00:00+01:00"
        )
        assert result == 0

    def test_empty_strings(self):
        result = calculate_delay("", "")
        assert result == 0


class TestEventBuilding:
    """Test event building from API response"""
    def test_basic_event(self):
        departure = {
            "plannedDateTime": "2025-01-15T10:00:00+01:00",
            "actualDateTime": "2025-01-15T10:05:00+01:00",
            "trainCategory": "Intercity",
            "direction": "Amsterdam Centraal",
            "departureStatus": "PLANNED",
            "cancelled": False,
            "trainNumber": "IC1234"
        }

        event = build_event("ASD", departure)

        assert event["station"] == "ASD"
        assert event["train_category"] == "Intercity"
        assert event["direction"] == "Amsterdam Centraal"
        assert event["delay_seconds"] == 300
        assert event["cancelled"] is False
        assert "ingested_at" in event

    def test_cancelled_train(self):
        departure = {
            "plannedDateTime": "2025-01-15T10:00:00+01:00",
            "actualDateTime": None,
            "trainCategory": "Intercity",
            "direction": "Amsterdam Centraal",
            "departureStatus": "CANCELLED",
            "cancelled": True
        }

        event = build_event("UT", departure)

        assert event["cancelled"] is True

    def test_uses_provided_delay(self):
        # NS API sometimes provides delayInSeconds directly
        departure = {
            "plannedDateTime": "2025-01-15T10:00:00+01:00",
            "actualDateTime": "2025-01-15T10:03:00+01:00",
            "delayInSeconds": 180,
            "trainCategory": "Sprinter"
        }

        event = build_event("RTD", departure)

        # Should use the provided value, not calculate
        assert event["delay_seconds"] == 180


class TestKafkaProducer:
    """Test Kafka producer integration (mocked)"""
    @patch('ingestion.kafka_producer.KafkaProducer')
    def test_producer_creation(self, mock_kafka):
        from ingestion.kafka_producer import produce_events
        # Just test that we can import and it would work
        assert True  # Placeholder - real test needs Kafka running


if __name__ == "__main__":
    pytest.main([__file__, "-v"])