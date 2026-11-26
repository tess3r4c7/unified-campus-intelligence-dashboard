"""Benchmark: Raw Unindexed JSONB Scan (`raw.events`) vs. Pre-Aggregated Star Schema (`marts.*`).

Measures:
  1. PostgreSQL internal execution time & shared buffer reads via `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`
  2. Client wall-clock latency (Cold run + 25 Warm runs: min, p50, p95, mean)
  3. Result equivalence verification (confirming Raw JSONB query and Star Schema Mart query
     return identical aggregate totals)

HTTP-level cache latency is measured separately by benchmarks/api_latency.py.

Fairness note: the raw query is the best you can do *without* a modelling layer
(no expression index on payload). An expression index would speed up the
filter but not the per-row JSON parsing and aggregation; see docs/04.

Usage:
    .\\.venv\\Scripts\\python benchmarks\\query_performance.py
"""
import json
import os
import statistics
import time

import psycopg

POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN", "postgresql://campus:campus@localhost:5433/campus"
)

# ---------------------------------------------------------------------------
# Workload 1: Hourly Footfall for a Location ("Central Library Main Gate")
# ---------------------------------------------------------------------------

RAW_FOOTFALL_SQL = """
SELECT
    jsonb_extract_path_text(payload, 'location') AS location,
    event_ts::date AS date_key,
    extract(hour FROM event_ts)::smallint AS hour,
    sum(CASE WHEN jsonb_extract_path_text(payload, 'direction') = 'in'
             THEN (jsonb_extract_path_text(payload, 'count'))::integer ELSE 0 END) AS total_in,
    sum(CASE WHEN jsonb_extract_path_text(payload, 'direction') = 'out'
             THEN (jsonb_extract_path_text(payload, 'count'))::integer ELSE 0 END) AS total_out,
    sum(CASE WHEN jsonb_extract_path_text(payload, 'direction') = 'in'
             THEN (jsonb_extract_path_text(payload, 'count'))::integer
             ELSE -(jsonb_extract_path_text(payload, 'count'))::integer END) AS net_flow,
    count(*)::integer AS reading_count
FROM raw.events
WHERE event_type = 'footfall'
  AND jsonb_extract_path_text(payload, 'location') = %s
GROUP BY 1, 2, 3
ORDER BY 2 DESC, 3 ASC
"""

MART_FOOTFALL_SQL = """
SELECT
    dl.location_name AS location,
    f.date_key,
    f.hour,
    f.total_in,
    f.total_out,
    f.net_flow,
    f.reading_count
FROM marts.fact_footfall_hourly f
JOIN marts.dim_location dl ON dl.location_id = f.location_id
WHERE dl.location_name = %s
ORDER BY f.date_key DESC, f.hour ASC
"""

# ---------------------------------------------------------------------------
# Workload 2: Daily Hostel Mess Ratings ("Rajendra Bhawan")
# ---------------------------------------------------------------------------

RAW_MESS_SQL = """
SELECT
    jsonb_extract_path_text(payload, 'hostel') AS hostel,
    event_ts::date AS date_key,
    jsonb_extract_path_text(payload, 'meal') AS meal,
    round(avg((jsonb_extract_path_text(payload, 'rating'))::smallint), 2) AS avg_rating,
    count(*)::integer AS rating_count,
    min((jsonb_extract_path_text(payload, 'rating'))::smallint) AS min_rating,
    max((jsonb_extract_path_text(payload, 'rating'))::smallint) AS max_rating
FROM raw.events
WHERE event_type = 'mess_feedback'
  AND jsonb_extract_path_text(payload, 'hostel') = %s
GROUP BY 1, 2, 3
ORDER BY 2 DESC, 3 ASC
"""

MART_MESS_SQL = """
SELECT
    dh.hostel_name AS hostel,
    m.date_key,
    m.meal,
    m.avg_rating,
    m.rating_count,
    m.min_rating,
    m.max_rating
FROM marts.fact_mess_daily m
JOIN marts.dim_hostel dh ON dh.hostel_id = m.hostel_id
WHERE dh.hostel_name = %s
ORDER BY m.date_key DESC, m.meal ASC
"""


def explain_analyze(conn: psycopg.Connection, sql: str, params: tuple) -> dict:
    """Run EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) and extract engine metrics."""
    with conn.cursor() as cur:
        cur.execute(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}", params)
        plan = cur.fetchone()[0][0]
        top = plan["Plan"]
        return {
            "node_type": top.get("Node Type"),
            "planning_ms": round(plan.get("Planning Time", 0.0), 3),
            "execution_ms": round(plan.get("Execution Time", 0.0), 3),
            "shared_hit_blocks": top.get("Shared Hit Blocks", 0),
            "shared_read_blocks": top.get("Shared Read Blocks", 0),
        }


def benchmark_query(conn: psycopg.Connection, sql: str, params: tuple, iterations: int = 25) -> dict:
    """Measure cold run (1st execution on fresh connection) and warm runs (subsequent N executions)."""
    # Cold run on a fresh cursor
    with conn.cursor() as cur:
        t0 = time.perf_counter()
        cur.execute(sql, params)
        rows = cur.fetchall()
        cold_ms = (time.perf_counter() - t0) * 1000

    warm_times = []
    with conn.cursor() as cur:
        for _ in range(iterations):
            t0 = time.perf_counter()
            cur.execute(sql, params)
            _ = cur.fetchall()
            warm_times.append((time.perf_counter() - t0) * 1000)

    warm_sorted = sorted(warm_times)
    p50 = statistics.median(warm_sorted)
    p95 = warm_sorted[int(0.95 * (len(warm_sorted) - 1))]
    explain = explain_analyze(conn, sql, params)

    return {
        "rows_returned": len(rows),
        "sample_first_row": [str(x) for x in rows[0]] if rows else None,
        "cold_client_ms": round(cold_ms, 2),
        "warm_client_min_ms": round(min(warm_sorted), 2),
        "warm_client_p50_ms": round(p50, 2),
        "warm_client_p95_ms": round(p95, 2),
        "warm_client_mean_ms": round(statistics.mean(warm_sorted), 2),
        "postgres_engine": explain,
        "_raw_rows": rows,
    }


def main() -> None:
    with psycopg.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    (SELECT count(*) FROM raw.events) AS raw_events,
                    (SELECT count(*) FROM staging.footfall) AS stg_footfall,
                    (SELECT count(*) FROM staging.mess_feedback) AS stg_mess,
                    (SELECT count(*) FROM marts.fact_footfall_hourly) AS fact_footfall,
                    (SELECT count(*) FROM marts.fact_mess_daily) AS fact_mess
                """
            )
            counts = dict(zip([d.name for d in cur.description], cur.fetchone()))

        loc = ("Central Library Main Gate",)
        raw_ff = benchmark_query(conn, RAW_FOOTFALL_SQL, loc)
        mart_ff = benchmark_query(conn, MART_FOOTFALL_SQL, loc)

        # Verify exact result equivalence between Raw JSONB query and Star Schema Mart query
        assert raw_ff["_raw_rows"] == mart_ff["_raw_rows"], (
            "Mismatch between raw JSONB aggregation and mart fact_footfall_hourly!"
        )
        del raw_ff["_raw_rows"]
        del mart_ff["_raw_rows"]

        hostel = ("Rajendra Bhawan",)
        raw_mess = benchmark_query(conn, RAW_MESS_SQL, hostel)
        mart_mess = benchmark_query(conn, MART_MESS_SQL, hostel)

        assert raw_mess["_raw_rows"] == mart_mess["_raw_rows"], (
            "Mismatch between raw JSONB aggregation and mart fact_mess_daily!"
        )
        del raw_mess["_raw_rows"]
        del mart_mess["_raw_rows"]

    ff_engine_speedup = round(
        raw_ff["postgres_engine"]["execution_ms"] / max(mart_ff["postgres_engine"]["execution_ms"], 0.001), 1
    )
    ff_client_speedup = round(
        raw_ff["warm_client_p50_ms"] / max(mart_ff["warm_client_p50_ms"], 0.001), 1
    )
    mess_engine_speedup = round(
        raw_mess["postgres_engine"]["execution_ms"] / max(mart_mess["postgres_engine"]["execution_ms"], 0.001), 1
    )
    mess_client_speedup = round(
        raw_mess["warm_client_p50_ms"] / max(mart_mess["warm_client_p50_ms"], 0.001), 1
    )

    report = {
        "dataset_counts": counts,
        "equivalence_verified": True,
        "footfall_hourly_benchmark": {
            "location": "Central Library Main Gate",
            "raw_jsonb_scan": raw_ff,
            "star_schema_mart": mart_ff,
            "postgres_engine_speedup_x": ff_engine_speedup,
            "client_p50_speedup_x": ff_client_speedup,
            "latency_reduction_pct": round((1 - mart_ff["postgres_engine"]["execution_ms"] / raw_ff["postgres_engine"]["execution_ms"]) * 100, 2),
        },
        "mess_daily_benchmark": {
            "hostel": "Rajendra Bhawan",
            "raw_jsonb_scan": raw_mess,
            "star_schema_mart": mart_mess,
            "postgres_engine_speedup_x": mess_engine_speedup,
            "client_p50_speedup_x": mess_client_speedup,
            "latency_reduction_pct": round((1 - mart_mess["postgres_engine"]["execution_ms"] / raw_mess["postgres_engine"]["execution_ms"]) * 100, 2),
        },
    }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
