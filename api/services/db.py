import os
import psycopg2
from psycopg2.extras import RealDictCursor
from contextlib import contextmanager
from typing import List, Dict, Optional
import logging

logger = logging.getLogger(__name__)


class Database:
    def __init__(self):
        self.host = os.getenv('POSTGRES_HOST', 'localhost')
        self.port = int(os.getenv('POSTGRES_PORT', '5432'))
        self.database = os.getenv('POSTGRES_DB', 'train_tracking')
        self.user = os.getenv('POSTGRES_USER', 'transport')
        self.password = os.getenv('POSTGRES_PASSWORD', 'transport123')

    def get_connection(self):
        return psycopg2.connect(
            host=self.host,
            port=self.port,
            database=self.database,
            user=self.user,
            password=self.password
        )

    @contextmanager
    def get_cursor(self):
        conn = self.get_connection()
        try:
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            yield cursor
            conn.commit()
        except Exception as e:
            conn.rollback()
            logger.error(f"Database error: {e}")
            raise
        finally:
            cursor.close()
            conn.close()

    def get_current_stations(self) -> List[Dict]:
        """Get current status of all stations."""
        with self.get_cursor() as cursor:
            cursor.execute("""
                SELECT station_code, station_name, station_city,
                       last_train_category, last_direction,
                       last_delay_seconds, last_status, last_cancelled,
                       last_update
                FROM station_state
                ORDER BY station_name
            """)
            return cursor.fetchall()

    def get_station_departures(self, station_code: str, limit: int = 50) -> List[Dict]:
        """Get recent departures for a station."""
        with self.get_cursor() as cursor:
            cursor.execute("""
                SELECT station_code, station_name, train_category,
                       direction, planned_departure, actual_departure,
                       delay_seconds, status, cancelled
                FROM departures
                WHERE station_code = %s
                ORDER BY processing_timestamp DESC
                LIMIT %s
            """, (station_code, limit))
            return cursor.fetchall()

    def get_delayed_trains(self, min_delay_seconds: int = 60) -> List[Dict]:
        """Get all trains with delays above threshold."""
        with self.get_cursor() as cursor:
            cursor.execute("""
                SELECT station_code, station_name, train_category,
                       direction, planned_departure, delay_seconds, status
                FROM departures
                WHERE delay_seconds >= %s
                ORDER BY delay_seconds DESC
                LIMIT 100
            """, (min_delay_seconds,))
            return cursor.fetchall()

    def get_station_metrics(self, station_code: Optional[str] = None,
                           hours: int = 24) -> List[Dict]:
        """Get aggregated metrics for stations."""
        with self.get_cursor() as cursor:
            if station_code:
                cursor.execute("""
                    SELECT station_code, date, hour,
                           total_departures, delayed_departures,
                           severely_delayed_departures, cancelled_departures,
                           avg_delay_seconds, on_time_percentage
                    FROM station_metrics
                    WHERE station_code = %s
                      AND date >= CURRENT_DATE - INTERVAL '1 day'
                    ORDER BY date DESC, hour DESC
                """, (station_code,))
            else:
                cursor.execute("""
                    SELECT station_code, date, hour,
                           total_departures, delayed_departures,
                           avg_delay_seconds, on_time_percentage
                    FROM station_metrics
                    WHERE date >= CURRENT_DATE - INTERVAL '1 day'
                    ORDER BY date DESC, hour DESC
                    LIMIT 100
                """)
            return cursor.fetchall()

    def get_recent_alerts(self, limit: int = 50) -> List[Dict]:
        """Get recent alerts."""
        with self.get_cursor() as cursor:
            cursor.execute("""
                SELECT alert_type, station_code, station_name,
                       delay_seconds, message, created_at
                FROM alerts
                ORDER BY timestamp DESC
                LIMIT %s
            """, (limit,))
            return cursor.fetchall()


# Singleton instance
db = Database()