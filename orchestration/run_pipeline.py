"""Standalone runner for the campus_daily_transform pipeline.

Executes the exact same task graph and SQL functions as the Airflow DAG
(`orchestration/dags/campus_daily_transform.py`), directly from the host
without requiring the Airflow container to be running.

Usage:
    .\\.venv\\Scripts\\python orchestration\\run_pipeline.py
    .\\.venv\\Scripts\\python orchestration\\run_pipeline.py --reset-watermarks
    .\\.venv\\Scripts\\python orchestration\\run_pipeline.py --full-backfill
"""
import argparse
import json
import os
import time

import psycopg

POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN",
    os.getenv("AIRFLOW_CONN_CAMPUS_PG", "postgresql://campus:campus@localhost:5433/campus"),
)


def run_sql_scalar(conn: psycopg.Connection, query: str):
    with conn.cursor() as cur:
        cur.execute(query)
        row = cur.fetchone()
        return row[0] if row else None


def run_sql_function(conn: psycopg.Connection, func_call: str, expect_rows: bool = False) -> dict:
    with conn.cursor() as cur:
        cur.execute(f"SELECT * FROM {func_call}")
        if expect_rows:
            cols = [d.name for d in cur.description]
            row = cur.fetchone()
            return dict(zip(cols, row)) if row else {}
        return {"result": cur.fetchone()[0]}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--reset-watermarks",
        action="store_true",
        help="Rewind staging.watermarks to 1970-01-01 without truncating staging tables (tests ON CONFLICT idempotency).",
    )
    parser.add_argument(
        "--full-backfill",
        action="store_true",
        help="Truncate staging + mart facts and rewind watermarks to 1970-01-01 to rebuild everything from raw.events.",
    )
    parser.add_argument(
        "--max-freshness-minutes",
        type=float,
        default=120.0,
        help="Maximum allowed age (in minutes) of the newest raw event (0 = skip freshness check for offline backfills).",
    )
    args = parser.parse_args()

    t0 = time.perf_counter()
    with psycopg.connect(POSTGRES_DSN, autocommit=True) as conn:
        if args.full_backfill:
            print("[backfill] Truncating staging and mart fact tables, resetting watermarks to epoch...")
            with conn.cursor() as cur:
                cur.execute(
                    "TRUNCATE staging.footfall, staging.mess_feedback, staging.event_registration, "
                    "marts.fact_footfall_hourly, marts.fact_mess_daily, marts.fact_event_registrations;"
                )
                cur.execute("UPDATE staging.watermarks SET last_watermark = '1970-01-01T00:00:00Z';")
        elif args.reset_watermarks:
            print("[idempotency-test] Resetting staging.watermarks to 1970-01-01 (keeping existing staging rows)...")
            with conn.cursor() as cur:
                cur.execute("UPDATE staging.watermarks SET last_watermark = '1970-01-01T00:00:00Z';")

        # 1. Quality checks on raw.events
        minutes_since = run_sql_scalar(
            conn, "SELECT extract(epoch FROM now() - max(ingested_at))/60 FROM raw.events"
        )
        if minutes_since is None:
            raise RuntimeError("raw.events is empty — no data has been ingested yet")
        print(f"[1/6] check_raw_freshness: latest event ingested {minutes_since:.1f} min ago")
        if args.max_freshness_minutes > 0 and minutes_since > args.max_freshness_minutes:
            raise RuntimeError(
                f"Freshness check failed: {minutes_since:.1f} min > limit {args.max_freshness_minutes} min"
            )

        raw_total = run_sql_scalar(conn, "SELECT count(*) FROM raw.events")
        print(f"[1/6] check_raw_row_count: raw.events has {raw_total} rows")
        if raw_total < 100:
            raise RuntimeError(f"Row count check failed: raw.events has {raw_total} < 100 rows")

        # 2. Incremental staging loads
        stg_results = {}
        for name, fn in [
            ("footfall", "staging.load_footfall()"),
            ("mess_feedback", "staging.load_mess_feedback()"),
            ("event_registration", "staging.load_event_registration()"),
        ]:
            res = run_sql_function(conn, fn, expect_rows=True)
            stg_results[name] = {
                "loaded": res.get("loaded", 0),
                "new_watermark": str(res.get("new_watermark")),
            }
            print(f"[2/6] load_staging_{name}: loaded={res.get('loaded', 0)}, watermark={res.get('new_watermark')}")

        # 3. Staging completeness check (bounded by watermark)
        raw_bounded = run_sql_scalar(
            conn,
            "SELECT "
            "(SELECT count(*) FROM raw.events e JOIN staging.watermarks w "
            "   ON w.table_name = 'staging.footfall' "
            "  WHERE e.event_type = 'footfall' AND e.ingested_at <= w.last_watermark) + "
            "(SELECT count(*) FROM raw.events e JOIN staging.watermarks w "
            "   ON w.table_name = 'staging.mess_feedback' "
            "  WHERE e.event_type = 'mess_feedback' AND e.ingested_at <= w.last_watermark) + "
            "(SELECT count(*) FROM raw.events e JOIN staging.watermarks w "
            "   ON w.table_name = 'staging.event_registration' "
            "  WHERE e.event_type = 'event_registration' AND e.ingested_at <= w.last_watermark)",
        )
        stg_total = run_sql_scalar(
            conn,
            "SELECT (SELECT count(*) FROM staging.footfall) + "
            "(SELECT count(*) FROM staging.mess_feedback) + "
            "(SELECT count(*) FROM staging.event_registration)",
        )
        print(f"[3/6] check_staging_completeness: raw_bounded={raw_bounded}, staging_total={stg_total}")
        if raw_bounded != stg_total:
            raise RuntimeError(f"Completeness check failed: raw_bounded={raw_bounded} != staging_total={stg_total}")

        # 4. Refresh dimensions
        dim_results = {}
        for fn in [
            "marts.refresh_dim_date()",
            "marts.refresh_dim_location()",
            "marts.refresh_dim_hostel()",
            "marts.refresh_dim_campus_event()",
        ]:
            r = run_sql_function(conn, fn)
            short_name = fn.split(".")[1].rstrip("()")
            dim_results[short_name] = r["result"]
        print(f"[4/6] refresh_dimensions: {dim_results}")

        # 5. Rebuild mart fact tables
        fact_results = {}
        for name, fn in [
            ("fact_footfall_hourly", "marts.rebuild_fact_footfall_hourly()"),
            ("fact_mess_daily", "marts.rebuild_fact_mess_daily()"),
            ("fact_event_registrations", "marts.rebuild_fact_event_registrations()"),
        ]:
            r = run_sql_function(conn, fn)
            fact_results[name] = r["result"]
        print(f"[5/6] rebuild_facts: {fact_results}")

        # 6. Final quality gate on marts
        mart_counts = {}
        for tbl in [
            "marts.fact_footfall_hourly",
            "marts.fact_mess_daily",
            "marts.fact_event_registrations",
        ]:
            c = run_sql_scalar(conn, f"SELECT count(*) FROM {tbl}")
            if c == 0:
                raise RuntimeError(f"Quality gate failed: {tbl} is empty")
            mart_counts[tbl] = c
        print(f"[6/6] check_marts_not_empty: {mart_counts}")

    elapsed = time.perf_counter() - t0
    print(
        json.dumps(
            {
                "status": "success",
                "elapsed_s": round(elapsed, 3),
                "staging": stg_results,
                "dimensions_upserted": dim_results,
                "facts_rebuilt": fact_results,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
