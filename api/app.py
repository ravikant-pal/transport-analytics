import os
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from typing import Optional, List
from pydantic import BaseModel
from datetime import datetime
import logging

from services.db import db
from services.cache import cache

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="NS Train Tracking API",
    description="Real-time train status tracking API",
    version="1.0.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ─────────────────────────────────────────────────────────────────────────────
# Response Models
# ─────────────────────────────────────────────────────────────────────────────

class Station(BaseModel):
    station_code: str
    station_name: str
    station_city: Optional[str] = None
    last_train_category: Optional[str] = None
    last_direction: Optional[str] = None
    last_delay_seconds: Optional[int] = None
    last_status: Optional[str] = None
    last_cancelled: Optional[bool] = None
    last_update: Optional[int] = None


class Departure(BaseModel):
    station_code: str
    station_name: str
    train_category: Optional[str] = None
    direction: Optional[str] = None
    planned_departure: Optional[str] = None
    actual_departure: Optional[str] = None
    delay_seconds: Optional[int] = None
    status: Optional[str] = None
    cancelled: Optional[bool] = None


class Alert(BaseModel):
    alert_type: str
    station_code: str
    station_name: Optional[str] = None
    delay_seconds: Optional[int] = None
    message: Optional[str] = None
    created_at: Optional[datetime] = None


class Metrics(BaseModel):
    station_code: str
    date: Optional[str] = None
    hour: Optional[int] = None
    total_departures: Optional[int] = None
    delayed_departures: Optional[int] = None
    avg_delay_seconds: Optional[float] = None
    on_time_percentage: Optional[float] = None


class HealthResponse(BaseModel):
    status: str
    postgres: bool
    redis: bool


# ─────────────────────────────────────────────────────────────────────────────
# API Routes
# ─────────────────────────────────────────────────────────────────────────────

@app.get("/", tags=["Health"])
def root():
    return {
        "service": "NS Train Tracking API",
        "version": "1.0.0",
        "status": "running"
    }


@app.get("/health", tags=["Health"], response_model=HealthResponse)
def health_check():
    """Check health of all dependencies."""
    postgres_ok = True
    redis_ok = cache.health_check()

    try:
        db.get_current_stations()
    except Exception:
        postgres_ok = False

    status = "healthy" if (postgres_ok and redis_ok) else "degraded"

    return HealthResponse(
        status=status,
        postgres=postgres_ok,
        redis=redis_ok
    )


@app.get("/stations", tags=["Stations"], response_model=List[Station])
def get_stations():
    """Get all stations with current status."""
    try:
        # Try cache first
        cached = cache.get_all_stations_latest()
        if cached:
            return [
                Station(
                    station_code=code,
                    station_name=data.get("stationName", code),
                    station_city=data.get("stationCity"),
                    last_train_category=data.get("trainCategory"),
                    last_direction=data.get("direction"),
                    last_delay_seconds=data.get("delaySeconds"),
                    last_status=data.get("status"),
                    last_cancelled=data.get("isCancelled"),
                    last_update=data.get("processingTimestamp")
                )
                for code, data in cached.items()
            ]

        # Fallback to database
        stations = db.get_current_stations()
        return [Station(**s) for s in stations]

    except Exception as e:
        logger.error(f"Error fetching stations: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/stations/{station_code}", tags=["Stations"], response_model=Station)
def get_station(station_code: str):
    """Get current status for a specific station."""
    try:
        # Try cache first
        cached = cache.get_station_latest(station_code)
        if cached:
            return Station(
                station_code=station_code,
                station_name=cached.get("stationName", station_code),
                station_city=cached.get("stationCity"),
                last_train_category=cached.get("trainCategory"),
                last_direction=cached.get("direction"),
                last_delay_seconds=cached.get("delaySeconds"),
                last_status=cached.get("status"),
                last_cancelled=cached.get("isCancelled"),
                last_update=cached.get("processingTimestamp")
            )

        # Fallback to database
        stations = db.get_current_stations()
        for s in stations:
            if s["station_code"].upper() == station_code.upper():
                return Station(**s)

        raise HTTPException(status_code=404, detail=f"Station {station_code} not found")

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching station {station_code}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/stations/{station_code}/departures", tags=["Departures"], response_model=List[Departure])
def get_station_departures(
    station_code: str,
    limit: int = Query(default=50, ge=1, le=200)
):
    """Get recent departures for a station."""
    try:
        departures = db.get_station_departures(station_code.upper(), limit)
        return [Departure(**d) for d in departures]
    except Exception as e:
        logger.error(f"Error fetching departures: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/delays", tags=["Delays"], response_model=List[Departure])
def get_delayed_trains(
    min_delay: int = Query(default=60, ge=0, description="Minimum delay in seconds")
):
    """Get all trains with delays above threshold."""
    try:
        departures = db.get_delayed_trains(min_delay)
        return [Departure(**d) for d in departures]
    except Exception as e:
        logger.error(f"Error fetching delayed trains: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/alerts", tags=["Alerts"], response_model=List[Alert])
def get_alerts(limit: int = Query(default=50, ge=1, le=200)):
    """Get recent alerts."""
    try:
        alerts = db.get_recent_alerts(limit)
        return [Alert(**a) for a in alerts]
    except Exception as e:
        logger.error(f"Error fetching alerts: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/metrics", tags=["Metrics"], response_model=List[Metrics])
def get_metrics(
    station_code: Optional[str] = Query(default=None, description="Filter by station code"),
    hours: int = Query(default=24, ge=1, le=168)
):
    """Get aggregated metrics."""
    try:
        metrics = db.get_station_metrics(
            station_code=station_code.upper() if station_code else None,
            hours=hours
        )
        return [Metrics(**m) for m in metrics]
    except Exception as e:
        logger.error(f"Error fetching metrics: {e}")
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    import uvicorn
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)