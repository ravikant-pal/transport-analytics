"""
Dashboard for NS Train Tracking - Real-time Monitoring
Flask-based dashboard with real-time updates via WebSocket
"""

import os
import json
import time
from datetime import datetime
from flask import Flask, render_template, jsonify, request
from flask_cors import CORS
import psycopg2
import redis
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = Flask(__name__, template_folder='templates', static_folder='static')
CORS(app)

# Configuration
POSTGRES_CONFIG = {
    'host': os.getenv('POSTGRES_HOST', 'localhost'),
    'port': int(os.getenv('POSTGRES_PORT', 5432)),
    'database': os.getenv('POSTGRES_DB', 'train_tracking'),
    'user': os.getenv('POSTGRES_USER', 'transport'),
    'password': os.getenv('POSTGRES_PASSWORD', 'transport123')
}

REDIS_CONFIG = {
    'host': os.getenv('REDIS_HOST', 'localhost'),
    'port': int(os.getenv('REDIS_PORT', 6379))
}


# ─────────────────────────────────────────────────────────────────────────────
# Database Connection
# ─────────────────────────────────────────────────────────────────────────────
def get_db_connection():
    return psycopg2.connect(**POSTGRES_CONFIG)


def get_redis_client():
    return redis.Redis(**REDIS_CONFIG, decode_responses=True)


# ─────────────────────────────────────────────────────────────────────────────
# Dashboard Routes
# ─────────────────────────────────────────────────────────────────────────────

@app.route('/')
def index():
    """Main dashboard page"""
    return render_template('dashboard.html')


# ─────────────────────────────────────────────────────────────────────────────
# API Endpoints for Dashboard
# ─────────────────────────────────────────────────────────────────────────────

@app.route('/api/dashboard/summary')
def dashboard_summary():
    """Get overall system summary"""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        # Get today's metrics
        cursor.execute("""
            SELECT
                COUNT(*) as total_departures,
                COUNT(*) FILTER (WHERE is_delayed = TRUE) as delayed,
                COUNT(*) FILTER (WHERE is_severely_delayed = TRUE) as severely_delayed,
                COUNT(*) FILTER (WHERE is_cancelled = TRUE) as cancelled,
                ROUND(AVG(delay_seconds), 1) as avg_delay,
                MAX(delay_seconds) as max_delay
            FROM departures
            WHERE processing_timestamp > (EXTRACT(EPOCH FROM NOW())::BIGINT - 86400000) * 1000
        """)
        result = cursor.fetchone()

        summary = {
            'total_departures': result[0] or 0,
            'delayed_departures': result[1] or 0,
            'severely_delayed': result[2] or 0,
            'cancelled': result[3] or 0,
            'avg_delay_seconds': float(result[4] or 0),
            'max_delay_seconds': result[5] or 0,
            'on_time_percentage': round((result[0] - result[1]) / (result[0] or 1) * 100, 1)
        }

        # Get active stations count
        cursor.execute("SELECT COUNT(DISTINCT station_code) FROM departures WHERE processing_timestamp > (EXTRACT(EPOCH FROM NOW())::BIGINT - 3600000) * 1000")
        summary['active_stations'] = cursor.fetchone()[0] or 0

        cursor.close()
        conn.close()

        return jsonify(summary)

    except Exception as e:
        logger.error(f"Error getting summary: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/dashboard/stations')
def dashboard_stations():
    """Get station status for dashboard grid"""
    try:
        redis_client = get_redis_client()

        # Try to get from Redis cache first
        cached = redis_client.get('dashboard:stations')
        if cached:
            return jsonify(json.loads(cached))

        # Fallback to PostgreSQL
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute("""
            SELECT
                station_code,
                station_name,
                station_city,
                last_delay_seconds,
                last_status,
                last_cancelled,
                last_update
            FROM station_state
            ORDER BY
                CASE
                    WHEN last_delay_seconds > 300 THEN 1
                    WHEN last_delay_seconds > 60 THEN 2
                    ELSE 3
                END,
                station_name
        """)

        stations = []
        for row in cursor.fetchall():
            status = 'good'
            if row[6] and (time.time() - row[6]) > 600:  # No update in 10 minutes
                status = 'stale'
            elif row[5]:  # Cancelled
                status = 'critical'
            elif row[3] and row[3] > 300:  # Severely delayed
                status = 'critical'
            elif row[3] and row[3] > 60:  # Delayed
                status = 'warning'

            stations.append({
                'code': row[0],
                'name': row[1],
                'city': row[2],
                'delay_seconds': row[3],
                'status': row[4],
                'cancelled': row[5],
                'last_update': row[6],
                'display_status': status
            })

        cursor.close()
        conn.close()

        # Cache for 30 seconds
        redis_client.setex('dashboard:stations', 30, json.dumps(stations))

        return jsonify(stations)

    except Exception as e:
        logger.error(f"Error getting stations: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/dashboard/alerts')
def dashboard_alerts():
    """Get recent critical alerts"""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute("""
            SELECT alert_type, station_code, station_name,
                   delay_seconds, message, created_at
            FROM alerts
            ORDER BY timestamp DESC
            LIMIT 20
        """)

        alerts = []
        for row in cursor.fetchall():
            alerts.append({
                'type': row[0],
                'station_code': row[1],
                'station_name': row[2],
                'delay_seconds': row[3],
                'message': row[4],
                'created_at': row[5].isoformat() if row[5] else None
            })

        cursor.close()
        conn.close()

        return jsonify(alerts)

    except Exception as e:
        logger.error(f"Error getting alerts: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/dashboard/trends')
def dashboard_trends():
    """Get hourly trends for the last 24 hours"""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute("""
            SELECT
                date_trunc('hour', to_timestamp(processing_timestamp/1000)) as hour,
                COUNT(*) as departures,
                COUNT(*) FILTER (WHERE delay_seconds > 0) as delayed,
                ROUND(AVG(delay_seconds), 1) as avg_delay
            FROM departures
            WHERE processing_timestamp > (EXTRACT(EPOCH FROM NOW())::BIGINT - 86400000) * 1000
            GROUP BY date_trunc('hour', to_timestamp(processing_timestamp/1000))
            ORDER BY hour
        """)

        trends = []
        for row in cursor.fetchall():
            on_time = row[1] - row[2]
            trends.append({
                'hour': row[0].isoformat() if row[0] else None,
                'total': row[1],
                'delayed': row[2],
                'on_time': on_time,
                'avg_delay': float(row[3] or 0)
            })

        cursor.close()
        conn.close()

        return jsonify(trends)

    except Exception as e:
        logger.error(f"Error getting trends: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/dashboard/top-delayed')
def dashboard_top_delayed():
    """Get top delayed trains"""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute("""
            SELECT station_code, station_name, direction,
                   planned_departure, delay_seconds
            FROM departures
            WHERE delay_seconds > 0
            ORDER BY delay_seconds DESC
            LIMIT 10
        """)

        delayed = []
        for row in cursor.fetchall():
            delayed.append({
                'station_code': row[0],
                'station_name': row[1],
                'direction': row[2],
                'planned_departure': row[3].isoformat() if row[3] else None,
                'delay_seconds': row[4]
            })

        cursor.close()
        conn.close()

        return jsonify(delayed)

    except Exception as e:
        logger.error(f"Error getting top delayed: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/health')
def health():
    """Health check endpoint"""
    try:
        conn = get_db_connection()
        conn.close()
        redis_ok = True
        try:
            r = get_redis_client()
            r.ping()
        except:
            redis_ok = False

        return jsonify({
            'status': 'healthy' if redis_ok else 'degraded',
            'postgres': True,
            'redis': redis_ok
        })
    except Exception as e:
        return jsonify({'status': 'unhealthy', 'error': str(e)}), 500


if __name__ == '__main__':
    port = int(os.getenv('PORT', 5000))
    app.run(host='0.0.0.0', port=port, debug=True)