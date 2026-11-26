"""FastAPI Analytical Serving Layer over the PostgreSQL Gold Star Schema (marts.*).

Exposes pre-aggregated campus intelligence metrics with a bounded in-memory
LRU + TTL cache:
  - GET  /health
  - GET  /api/v1/footfall/hourly
  - GET  /api/v1/mess/ratings
  - GET  /api/v1/events/registrations
  - GET  /api/v1/pipeline/metrics
  - POST /api/v1/cache/clear

All data served is SIMULATED (`simulated: true`).
"""
from collections import OrderedDict
from datetime import date
import os
import threading
import time
from typing import Any, Optional

from fastapi import FastAPI, Query
import psycopg
from psycopg.rows import dict_row

from ml.anomaly_detection import MODEL_NAME, query_anomalies, run_anomaly_detection

POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN", "postgresql://campus:campus@localhost:5433/campus"
)
CACHE_TTL_SECONDS = float(os.getenv("CACHE_TTL_SECONDS", "30"))
CACHE_MAX_SIZE = int(os.getenv("CACHE_MAX_SIZE", "256"))


# ---------------------------------------------------------------------------
# Bounded LRU + TTL In-Memory Cache (O(1) lookup, thread-safe)
# ---------------------------------------------------------------------------

class TTLCache:
    """Thread-safe bounded LRU cache with time-to-live (TTL) expiration.

    Uses `collections.OrderedDict` + `time.monotonic()` so every `get` and `set`
    runs in O(1) amortized time and memory is strictly capped at `max_size`.
    """

    def __init__(self, ttl_seconds: float = 30.0, max_size: int = 256) -> None:
        self.ttl_seconds = ttl_seconds
        self.max_size = max_size
        self._store: OrderedDict[str, tuple[float, Any]] = OrderedDict()
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0

    def get(self, key: str) -> Optional[Any]:
        now = time.monotonic()
        with self._lock:
            if key not in self._store:
                self.misses += 1
                return None
            expires_at, value = self._store[key]
            if now >= expires_at:
                # Lazy expiration: remove stale entry on access
                del self._store[key]
                self.misses += 1
                return None
            # Mark as recently used (move to end of OrderedDict)
            self._store.move_to_end(key)
            self.hits += 1
            return value

    def set(self, key: str, value: Any) -> None:
        expires_at = time.monotonic() + self.ttl_seconds
        with self._lock:
            if key in self._store:
                self._store.move_to_end(key)
            self._store[key] = (expires_at, value)
            if len(self._store) > self.max_size:
                # Evict least-recently-used (oldest) key from front
                self._store.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._store.clear()
            self.hits = 0
            self.misses = 0

    def stats(self) -> dict[str, Any]:
        with self._lock:
            total = self.hits + self.misses
            return {
                "entries": len(self._store),
                "max_size": self.max_size,
                "ttl_seconds": self.ttl_seconds,
                "hits": self.hits,
                "misses": self.misses,
                "hit_rate_pct": round((self.hits / total) * 100, 1) if total else 0.0,
            }


cache = TTLCache(ttl_seconds=CACHE_TTL_SECONDS, max_size=CACHE_MAX_SIZE)

app = FastAPI(
    title="Unified Campus Intelligence API",
    description=(
        "Analytical serving API over the PostgreSQL Medallion Star Schema (`marts.*`). "
        "All data is simulated for IIT Roorkee (MaRS) placement project demonstration."
    ),
    version="1.0.0",
)


def query_rows(sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    """Execute a read-only SQL query and return rows as dictionaries.

    Opens a new connection per request: simple and correct for a demo with a
    handful of users (~1-3 ms of the miss latency is connection setup). Under
    real load you'd use a pool (psycopg_pool.ConnectionPool) instead.
    """
    with psycopg.connect(POSTGRES_DSN, row_factory=dict_row, connect_timeout=3) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return list(cur.fetchall())


def cached_query(cache_key: str, sql: str, params: tuple = ()) -> dict[str, Any]:
    """Check TTL cache first; on miss, query Postgres marts and cache the result."""
    t0 = time.perf_counter()
    hit = cache.get(cache_key)
    if hit is not None:
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 3)
        return {
            "simulated": True,
            "cached": True,
            "query_ms": elapsed_ms,
            "count": len(hit),
            "data": hit,
        }

    rows = query_rows(sql, params)
    cache.set(cache_key, rows)
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 3)
    return {
        "simulated": True,
        "cached": False,
        "query_ms": elapsed_ms,
        "count": len(rows),
        "data": rows,
    }


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@app.get("/health")
def health() -> dict[str, Any]:
    """Database liveness check, warehouse row counts, and cache telemetry."""
    t0 = time.perf_counter()
    rows = query_rows(
        """
        SELECT
            (SELECT count(*) FROM raw.events) AS raw_events,
            (SELECT count(*) FROM staging.footfall) AS stg_footfall,
            (SELECT count(*) FROM staging.mess_feedback) AS stg_mess,
            (SELECT count(*) FROM staging.event_registration) AS stg_registrations,
            (SELECT count(*) FROM marts.fact_footfall_hourly) AS fact_footfall_hourly,
            (SELECT count(*) FROM marts.fact_mess_daily) AS fact_mess_daily,
            (SELECT count(*) FROM marts.fact_event_registrations) AS fact_event_registrations
        """
    )
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
    return {
        "status": "healthy",
        "simulated": True,
        "db_ping_ms": elapsed_ms,
        "warehouse_counts": rows[0] if rows else {},
        "cache": cache.stats(),
    }


@app.get("/api/v1/footfall/hourly")
def get_hourly_footfall(
    location: Optional[str] = Query(default=None, description="Exact location name filter"),
    target_date: Optional[date] = Query(default=None, alias="date", description="Single date filter (YYYY-MM-DD)"),
    start_date: Optional[date] = Query(default=None, description="Start date inclusive (YYYY-MM-DD)"),
    end_date: Optional[date] = Query(default=None, description="End date inclusive (YYYY-MM-DD)"),
) -> dict[str, Any]:
    """Return hourly footfall aggregates from `marts.fact_footfall_hourly`."""
    cache_key = f"footfall:{location}:{target_date}:{start_date}:{end_date}"
    sql = """
        SELECT
            dl.location_name AS location,
            f.date_key,
            f.hour,
            dd.day_of_week,
            dd.is_weekend,
            f.total_in,
            f.total_out,
            f.net_flow,
            f.reading_count
        FROM marts.fact_footfall_hourly f
        JOIN marts.dim_location dl ON dl.location_id = f.location_id
        JOIN marts.dim_date dd ON dd.date_key = f.date_key
        WHERE (%s::text IS NULL OR dl.location_name = %s)
          AND (%s::date IS NULL OR f.date_key = %s)
          AND (%s::date IS NULL OR f.date_key >= %s)
          AND (%s::date IS NULL OR f.date_key <= %s)
        ORDER BY f.date_key DESC, f.hour ASC, dl.location_name ASC
    """
    params = (
        location, location,
        target_date, target_date,
        start_date, start_date,
        end_date, end_date,
    )
    return cached_query(cache_key, sql, params)


@app.get("/api/v1/mess/ratings")
def get_mess_ratings(
    hostel: Optional[str] = Query(default=None, description="Exact hostel name filter"),
    meal: Optional[str] = Query(default=None, description="Meal filter: breakfast, lunch, snacks, dinner"),
    start_date: Optional[date] = Query(default=None, description="Start date inclusive (YYYY-MM-DD)"),
    end_date: Optional[date] = Query(default=None, description="End date inclusive (YYYY-MM-DD)"),
) -> dict[str, Any]:
    """Return daily hostel mess ratings from `marts.fact_mess_daily`."""
    cache_key = f"mess:{hostel}:{meal}:{start_date}:{end_date}"
    sql = """
        SELECT
            dh.hostel_name AS hostel,
            m.date_key,
            m.meal,
            dd.is_weekend,
            m.avg_rating::float8 AS avg_rating,
            m.rating_count,
            m.min_rating,
            m.max_rating
        FROM marts.fact_mess_daily m
        JOIN marts.dim_hostel dh ON dh.hostel_id = m.hostel_id
        JOIN marts.dim_date dd ON dd.date_key = m.date_key
        WHERE (%s::text IS NULL OR dh.hostel_name = %s)
          AND (%s::text IS NULL OR m.meal = %s)
          AND (%s::date IS NULL OR m.date_key >= %s)
          AND (%s::date IS NULL OR m.date_key <= %s)
        ORDER BY m.date_key DESC, m.avg_rating DESC, dh.hostel_name ASC
    """
    params = (
        hostel, hostel,
        meal, meal,
        start_date, start_date,
        end_date, end_date,
    )
    return cached_query(cache_key, sql, params)


@app.get("/api/v1/events/registrations")
def get_event_registrations(
    event_id: Optional[str] = Query(default=None, description="Campus event ID filter (e.g. MARS-WS-01)"),
    start_date: Optional[date] = Query(default=None, description="Start date inclusive (YYYY-MM-DD)"),
    end_date: Optional[date] = Query(default=None, description="End date inclusive (YYYY-MM-DD)"),
) -> dict[str, Any]:
    """Return campus event registration and cancellation funnel metrics."""
    cache_key = f"events:{event_id}:{start_date}:{end_date}"
    sql = """
        SELECT
            r.campus_event_id,
            de.campus_event_name,
            r.date_key,
            dd.is_weekend,
            r.registrations,
            r.cancellations,
            r.net_signups,
            CASE
                WHEN r.registrations > 0
                THEN round((r.cancellations::numeric / r.registrations) * 100, 2)::float8
                ELSE 0.0
            END AS cancellation_rate_pct
        FROM marts.fact_event_registrations r
        JOIN marts.dim_campus_event de ON de.campus_event_id = r.campus_event_id
        JOIN marts.dim_date dd ON dd.date_key = r.date_key
        WHERE (%s::text IS NULL OR r.campus_event_id = %s)
          AND (%s::date IS NULL OR r.date_key >= %s)
          AND (%s::date IS NULL OR r.date_key <= %s)
        ORDER BY r.date_key DESC, r.net_signups DESC
    """
    params = (
        event_id, event_id,
        start_date, start_date,
        end_date, end_date,
    )
    return cached_query(cache_key, sql, params)


@app.get("/api/v1/pipeline/metrics")
def get_pipeline_metrics() -> dict[str, Any]:
    """Return end-to-end pipeline observability metrics (freshness, watermarks, latency)."""
    raw_summary = query_rows(
        """
        SELECT
            count(*) AS total_raw_events,
            min(event_ts) AS earliest_event_ts,
            max(event_ts) AS latest_event_ts,
            max(ingested_at) AS latest_ingested_at,
            round((extract(epoch FROM now() - max(ingested_at)) / 60)::numeric, 2)::float8 AS minutes_since_last_ingest,
            round((percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM ingested_at - kafka_ts)) * 1000)::numeric, 1)::float8 AS latency_p50_ms,
            round((percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM ingested_at - kafka_ts)) * 1000)::numeric, 1)::float8 AS latency_p95_ms
        FROM raw.events
        """
    )[0]

    watermarks = query_rows(
        """
        SELECT table_name, last_watermark
        FROM staging.watermarks
        ORDER BY table_name
        """
    )

    partition_dist = query_rows(
        """
        SELECT
            kafka_partition,
            count(*) AS messages,
            round((count(*)::numeric / sum(count(*)) OVER ()) * 100, 1)::float8 AS share_pct
        FROM raw.events
        GROUP BY kafka_partition
        ORDER BY kafka_partition
        """
    )

    return {
        "simulated": True,
        "raw_summary": raw_summary,
        "watermarks": watermarks,
        "partition_distribution": partition_dist,
        "cache": cache.stats(),
    }


@app.get("/api/v1/footfall/anomalies")
def get_footfall_anomalies(
    location: Optional[str] = Query(default=None, description="Exact location name filter"),
    only_anomalies: bool = Query(default=True, description="Return only flagged anomalous hours"),
    refresh: bool = Query(default=False, description="Re-run IsolationForest model before querying"),
) -> dict[str, Any]:
    """Return footfall anomalies (seasonal robust-z features + IsolationForest) from `marts.fact_footfall_anomalies`."""
    t0 = time.perf_counter()
    if refresh:
        run_anomaly_detection(persist=True, dsn=POSTGRES_DSN)
        cache.clear()

    cache_key = f"anomalies:{location}:{only_anomalies}"
    hit = cache.get(cache_key)
    if hit is not None:
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 3)
        return {
            "simulated": True,
            "cached": True,
            "model": MODEL_NAME,
            "query_ms": elapsed_ms,
            "count": len(hit),
            "data": hit,
        }

    rows = query_anomalies(location=location, only_anomalies=only_anomalies, dsn=POSTGRES_DSN)
    cache.set(cache_key, rows)
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 3)
    return {
        "simulated": True,
        "cached": False,
        "model": MODEL_NAME,
        "query_ms": elapsed_ms,
        "count": len(rows),
        "data": rows,
    }


@app.post("/api/v1/cache/clear")
def clear_cache() -> dict[str, Any]:
    """Flush the in-memory TTL cache."""
    cache.clear()
    return {"status": "cleared", "cache": cache.stats()}
