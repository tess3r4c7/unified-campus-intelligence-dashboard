"""Tests for Week 3 Serving Layer (FastAPI + TTLCache) and Query Performance Benchmarks."""
import sys
import time
from pathlib import Path

import pytest

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from ml.anomaly_detection import score_rows
from serving.api.main import (
    TTLCache,
    clear_cache,
    get_event_registrations,
    get_footfall_anomalies,
    get_hourly_footfall,
    get_mess_ratings,
    get_pipeline_metrics,
    health,
)


def test_ttl_cache_hit_miss_and_expiry():
    """Verify TTLCache O(1) lookup, hit/miss counters, and TTL expiration."""
    c = TTLCache(ttl_seconds=0.05, max_size=3)

    assert c.get("k1") is None
    assert c.misses == 1
    assert c.hits == 0

    c.set("k1", [1, 2, 3])
    assert c.get("k1") == [1, 2, 3]
    assert c.hits == 1

    # Wait for TTL expiration
    time.sleep(0.07)
    assert c.get("k1") is None
    assert c.misses == 2


def test_ttl_cache_lru_eviction():
    """Verify TTLCache evicts least-recently-used key when max_size is exceeded."""
    c = TTLCache(ttl_seconds=60.0, max_size=2)
    c.set("a", 1)
    c.set("b", 2)
    # Access "a" so "b" becomes the least-recently-used key
    assert c.get("a") == 1
    # Adding "c" must evict "b", keeping "a" and "c"
    c.set("c", 3)
    assert c.get("b") is None
    assert c.get("a") == 1
    assert c.get("c") == 3


def test_fastapi_endpoints_and_caching():
    """Verify FastAPI analytical endpoints return valid Star Schema data and cache hits."""
    try:
        h = health()
    except Exception:
        pytest.skip("Postgres warehouse not reachable")

    assert h["status"] == "healthy"
    assert h["simulated"] is True
    assert h["warehouse_counts"]["raw_events"] > 0

    clear_cache()

    # 1st call -> cache miss (queries Postgres)
    r1 = get_hourly_footfall(location="Central Library Main Gate", target_date=None, start_date=None, end_date=None)
    assert r1["simulated"] is True
    assert r1["cached"] is False
    assert r1["count"] > 0

    # 2nd identical call -> cache hit
    r2 = get_hourly_footfall(location="Central Library Main Gate", target_date=None, start_date=None, end_date=None)
    assert r2["cached"] is True
    assert r2["count"] == r1["count"]
    assert r2["data"] == r1["data"]

    # Mess ratings endpoint
    m1 = get_mess_ratings(hostel="Rajendra Bhawan", meal=None, start_date=None, end_date=None)
    assert m1["count"] > 0
    assert all(1.0 <= row["avg_rating"] <= 5.0 for row in m1["data"])

    # Event registrations endpoint
    e1 = get_event_registrations(event_id="MARS-WS-01", start_date=None, end_date=None)
    assert e1["count"] > 0
    assert all(row["campus_event_id"] == "MARS-WS-01" for row in e1["data"])

    # Pipeline observability metrics
    pm = get_pipeline_metrics()
    assert pm["raw_summary"]["total_raw_events"] > 0
    assert len(pm["watermarks"]) == 3

    # ML Anomaly detection endpoint (refresh=True re-scores the current facts)
    anom = get_footfall_anomalies(location=None, only_anomalies=True, refresh=True)
    assert anom["simulated"] is True
    assert anom["count"] > 0
    assert all(row["is_anomaly"] is True for row in anom["data"])


def _hour(day, hour, total_in, total_out, ticks, weekend=False):
    return {"location_id": 1, "location": "Central Library Main Gate", "date_key": f"2026-10-{day:02d}",
            "hour": hour, "is_weekend": weekend, "total_in": total_in, "total_out": total_out,
            "net_flow": total_in - total_out, "reading_count": ticks}


def _two_weeks_with_daily_peak():
    """14 days x 16 open hours. Every evening (20-23) is ~3x busier than the morning: that's normal."""
    rows = []
    for day in range(1, 15):
        for hour in range(8, 24):
            base = 300 if hour >= 20 else 100
            jitter = (day * 7 + hour * 3) % 11 - 5  # deterministic small noise
            rows.append(_hour(day, hour, base + jitter, base - jitter, base // 10))
    return rows


def test_seasonal_detector_flags_planted_anomalies_not_daily_peaks():
    """Offline: a surge and a stuck sensor are flagged; normal evening peaks are not."""
    rows = _two_weeks_with_daily_peak()
    for r in rows:
        if (r["date_key"], r["hour"]) == ("2026-10-09", 10):   # surge: morning hour at 3.5x its baseline
            r.update(total_in=350, total_out=340, net_flow=10, reading_count=35)
        if (r["date_key"], r["hour"]) == ("2026-10-11", 15):   # stuck sensor: every reading counted as "in"
            r.update(total_in=200, total_out=0, net_flow=200)

    scored = score_rows(rows, contamination=0.01)
    flagged = {(r["date_key"], r["hour"]): r for r in scored if r["is_anomaly"]}
    assert ("2026-10-09", 10) in flagged
    assert "Crowd surge" in flagged[("2026-10-09", 10)]["anomaly_reason"]
    assert ("2026-10-11", 15) in flagged
    assert "imbalance" in flagged[("2026-10-11", 15)]["anomaly_reason"]
    # The evening peak (hours 20-23) is the normal daily rhythm: it must not dominate the alerts.
    assert sum(1 for (_, h) in flagged if h >= 20) <= 1


def test_backfill_profile_plants_ground_truth_and_respects_time_window():
    from datetime import datetime
    from itertools import islice

    from campus_pipeline.simulator import IST, BackfillProfile, generate

    now = datetime(2026, 10, 21, 15, 30, tzinfo=IST)
    profile = BackfillProfile(days=7, anomalies=6, seed=3, now=now)
    assert len(profile.truth) == 6
    assert {a["type"] for a in profile.truth} == {"surge", "stuck_sensor"}

    import json
    for label, _key, value in islice(generate(seed=3, profile=profile), 3000):
        if label == "valid":
            ts = datetime.fromisoformat(json.loads(value)["event_ts"])
            assert profile.start <= ts < profile.end
