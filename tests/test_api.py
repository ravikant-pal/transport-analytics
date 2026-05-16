"""
Unit tests for the REST API
"""
import pytest
from unittest.mock import Mock, patch, MagicMock
import sys
import os

# Add project root to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from api.app import (
    Station,
    Departure,
    Alert,
    Metrics,
    HealthResponse
)


class TestStationModel:
    def test_station_creation(self):
        station = Station(
            station_code="ASD",
            station_name="Amsterdam Centraal",
            station_city="Amsterdam",
            last_delay_seconds=120,
            last_status="PLANNED"
        )

        assert station.station_code == "ASD"
        assert station.station_name == "Amsterdam Centraal"
        assert station.last_delay_seconds == 120


class TestDepartureModel:
    def test_departure_creation(self):
        departure = Departure(
            station_code="UT",
            station_name="Utrecht Centraal",
            train_category="Intercity",
            direction="Den Haag Centraal",
            delay_seconds=60,
            cancelled=False
        )

        assert departure.station_code == "UT"
        assert departure.delay_seconds == 60
        assert departure.cancelled is False


class TestAPIEndpoints:
    """Test API endpoints with mocked database"""
    @patch('api.app.db')
    def test_get_stations(self, mock_db):
        mock_db.get_current_stations.return_value = [
            {
                'station_code': 'ASD',
                'station_name': 'Amsterdam Centraal',
                'station_city': 'Amsterdam',
                'last_delay_seconds': 120,
                'last_status': 'PLANNED',
                'last_cancelled': False,
                'last_update': 1234567890
            }
        ]

        from api.app import get_stations
        result = get_stations()

        assert len(result) == 1
        assert result[0].station_code == "ASD"

    @patch('api.app.db')
    def test_get_delayed_trains(self, mock_db):
        mock_db.get_delayed_trains.return_value = [
            {
                'station_code': 'RTD',
                'station_name': 'Rotterdam Centraal',
                'train_category': 'Intercity',
                'direction': 'Amsterdam',
                'planned_departure': '2025-01-15T10:00:00',
                'delay_seconds': 300,
                'status': 'PLANNED'
            }
        ]

        from api.app import get_delayed_trains
        result = get_delayed_trains(min_delay=60)

        assert len(result) == 1
        assert result[0].delay_seconds == 300


class TestHealthCheck:
    @patch('api.app.cache')
    @patch('api.app.db')
    def test_healthy_status(self, mock_db, mock_cache):
        mock_db.get_current_stations.return_value = []
        mock_cache.health_check.return_value = True

        from api.app import health_check
        result = health_check()

        assert result.status == "healthy"
        assert result.postgres is True
        assert result.redis is True


if __name__ == "__main__":
    pytest.main([__file__, "-v"])