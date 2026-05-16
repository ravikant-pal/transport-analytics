import os
import json
import redis
from typing import Optional, Dict, List
import logging

logger = logging.getLogger(__name__)


class Cache:
    def __init__(self):
        self.host = os.getenv('REDIS_HOST', 'localhost')
        self.port = int(os.getenv('REDIS_PORT', '6379'))
        self.client = redis.Redis(
            host=self.host,
            port=self.port,
            decode_responses=True,
            socket_connect_timeout=5
        )

    def get_station_latest(self, station_code: str) -> Optional[Dict]:
        """Get latest departure for a station from cache."""
        try:
            key = f"station:{station_code}:latest"
            data = self.client.get(key)
            if data:
                return json.loads(data)
        except redis.RedisError as e:
            logger.error(f"Redis error: {e}")
        return None

    def get_all_stations_latest(self) -> Dict[str, Dict]:
        """Get latest departures for all active stations."""
        result = {}
        try:
            stations = self.client.smembers("active_stations")
            for station in stations:
                data = self.get_station_latest(station)
                if data:
                    result[station] = data
        except redis.RedisError as e:
            logger.error(f"Redis error: {e}")
        return result

    def set_station_latest(self, station_code: str, data: Dict, ttl: int = 300):
        """Cache latest departure for a station."""
        try:
            key = f"station:{station_code}:latest"
            self.client.setex(key, ttl, json.dumps(data))
            self.client.sadd("active_stations", station_code)
            self.client.expire("active_stations", ttl)
        except redis.RedisError as e:
            logger.error(f"Redis error: {e}")

    def get_cached_value(self, key: str) -> Optional[str]:
        """Get a generic cached value."""
        try:
            return self.client.get(key)
        except redis.RedisError as e:
            logger.error(f"Redis error: {e}")
            return None

    def set_cached_value(self, key: str, value: str, ttl: int = 60):
        """Set a generic cached value."""
        try:
            self.client.setex(key, ttl, value)
        except redis.RedisError as e:
            logger.error(f"Redis error: {e}")

    def health_check(self) -> bool:
        """Check if Redis is available."""
        try:
            return self.client.ping()
        except redis.RedisError:
            return False


# Singleton instance
cache = Cache()