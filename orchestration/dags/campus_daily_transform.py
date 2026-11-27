"""
campus_daily_transform DAG

Runs once per day (or on-demand / backfill). Orchestrates the full
raw → staging → marts pipeline:

    1. Data quality checks on raw.events (freshness, row count)
    2. Incremental staging loads (watermark-based, idempotent)
    3. Refresh dimension tables
    4. Rebuild mart aggregate facts
    5. Final row-count quality check on marts

Every task calls a SQL function via psycopg, keeping logic in the database
(not scattered across Python). The DAG itself is pure orchestration.

Idempotency:
  - Staging loads use ON CONFLICT DO NOTHING + a watermark table.
  - Mart rebuilds are TRUNCATE + INSERT (full rebuild, idempotent by definition).
  - Re-running a DAG run (clear + retry, or backfill) produces the same result.

Connection: uses the AIRFLOW_CONN_CAMPUS_PG env var set in docker-compose.yml.
"""

from contextlib import closing
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowFailException

try:
    import psycopg as _pg  # psycopg3 (host venv)
except ImportError:
    import psycopg2 as _pg  # pre-installed in apache/airflow image (zero runtime pip install)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

CAMPUS_DSN = "postgresql://campus:campus@postgres:5432/campus"


def _run_sql_function(func_call: str, expect_rows: bool = False) -> dict:
    """Call a Postgres function and return the result as a dict."""
    with closing(_pg.connect(CAMPUS_DSN)) as conn:
        with conn, conn.cursor() as cur:
            cur.execute(f"SELECT * FROM {func_call}")
            if expect_rows:
                cols = [d[0] for d in cur.description]
                row = cur.fetchone()
                return dict(zip(cols, row)) if row else {}
            else:
                return {"result": cur.fetchone()[0]}


def _run_sql_scalar(query: str):
    """Run a SQL query and return the scalar result."""
    with closing(_pg.connect(CAMPUS_DSN)) as conn:
        with conn, conn.cursor() as cur:
            cur.execute(query)
            return cur.fetchone()[0]


# ---------------------------------------------------------------------------
# Task callables
# ---------------------------------------------------------------------------

def check_raw_freshness(**context):
    """Fail if no raw data has arrived in the last 2 hours."""
    minutes_since = _run_sql_scalar(
        "SELECT extract(epoch FROM now() - max(ingested_at))/60 FROM raw.events"
    )
    if minutes_since is None:
        raise AirflowFailException("raw.events is empty — no data has been ingested yet")
    print(f"Last raw event ingested {minutes_since:.1f} minutes ago")
    if minutes_since > 120:
        raise AirflowFailException(
            f"Data freshness check failed: last event was {minutes_since:.0f} min ago (limit: 120)"
        )


def check_raw_row_count(**context):
    """Fail if raw.events has fewer than 100 rows (sanity check)."""
    count = _run_sql_scalar("SELECT count(*) FROM raw.events")
    print(f"raw.events has {count} rows")
    if count < 100:
        raise AirflowFailException(f"raw.events has only {count} rows (expected >= 100)")


def load_staging_footfall(**context):
    result = _run_sql_function("staging.load_footfall()", expect_rows=True)
    print(f"Footfall: loaded {result.get('loaded', 0)} rows, watermark → {result.get('new_watermark')}")
    return result


def load_staging_mess_feedback(**context):
    result = _run_sql_function("staging.load_mess_feedback()", expect_rows=True)
    print(f"Mess feedback: loaded {result.get('loaded', 0)} rows, watermark → {result.get('new_watermark')}")
    return result


def load_staging_event_registration(**context):
    result = _run_sql_function("staging.load_event_registration()", expect_rows=True)
    print(f"Event registration: loaded {result.get('loaded', 0)} rows, watermark → {result.get('new_watermark')}")
    return result


def refresh_dimensions(**context):
    """Refresh all dimension tables. Order doesn't matter (no deps between them)."""
    results = {}
    for func in ["marts.refresh_dim_date()", "marts.refresh_dim_location()",
                  "marts.refresh_dim_hostel()", "marts.refresh_dim_campus_event()"]:
        r = _run_sql_function(func)
        name = func.split(".")[1].split("(")[0]
        results[name] = r["result"]
        print(f"  {name}: {r['result']} rows upserted")
    return results


def rebuild_fact_footfall(**context):
    result = _run_sql_function("marts.rebuild_fact_footfall_hourly()")
    print(f"Hourly footfall facts: {result['result']} rows")
    return result


def rebuild_fact_mess(**context):
    result = _run_sql_function("marts.rebuild_fact_mess_daily()")
    print(f"Daily mess facts: {result['result']} rows")
    return result


def rebuild_fact_registrations(**context):
    result = _run_sql_function("marts.rebuild_fact_event_registrations()")
    print(f"Event registration facts: {result['result']} rows")
    return result


def check_marts_not_empty(**context):
    """Final quality gate: every mart fact table must have at least 1 row."""
    tables = [
        "marts.fact_footfall_hourly",
        "marts.fact_mess_daily",
        "marts.fact_event_registrations",
    ]
    for t in tables:
        count = _run_sql_scalar(f"SELECT count(*) FROM {t}")
        print(f"  {t}: {count} rows")
        if count == 0:
            raise AirflowFailException(f"{t} is empty after rebuild")


def check_staging_completeness(**context):
    """Staging row count must equal raw row count up to each table's watermark.

    Bounding raw.events by last_watermark makes this check safe even when the
    streaming consumer is concurrently inserting new rows into raw.events.
    """
    raw_count = _run_sql_scalar(
        "SELECT "
        "(SELECT count(*) FROM raw.events e JOIN staging.watermarks w "
        "   ON w.table_name = 'staging.footfall' "
        "  WHERE e.event_type = 'footfall' AND e.ingested_at <= w.last_watermark) + "
        "(SELECT count(*) FROM raw.events e JOIN staging.watermarks w "
        "   ON w.table_name = 'staging.mess_feedback' "
        "  WHERE e.event_type = 'mess_feedback' AND e.ingested_at <= w.last_watermark) + "
        "(SELECT count(*) FROM raw.events e JOIN staging.watermarks w "
        "   ON w.table_name = 'staging.event_registration' "
        "  WHERE e.event_type = 'event_registration' AND e.ingested_at <= w.last_watermark)"
    )
    stg_count = _run_sql_scalar(
        "SELECT (SELECT count(*) FROM staging.footfall) + "
        "(SELECT count(*) FROM staging.mess_feedback) + "
        "(SELECT count(*) FROM staging.event_registration)"
    )
    print(f"raw (up to watermark): {raw_count}, staging total: {stg_count}")
    if stg_count != raw_count:
        raise AirflowFailException(
            f"Staging completeness check failed: raw={raw_count}, staging={stg_count}"
        )


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

default_args = {
    "owner": "campus",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=10),
}

with DAG(
    dag_id="campus_daily_transform",
    default_args=default_args,
    description="raw → staging → marts with quality checks",
    # Daily at 02:00 IST (20:30 UTC previous day)
    schedule="30 20 * * *",
    start_date=datetime(2026, 10, 1),
    catchup=False,                     # don't auto-backfill on first deploy
    max_active_runs=1,                 # one run at a time (idempotent, but no point in parallel)
    tags=["campus", "etl", "daily"],
) as dag:

    # --- Quality checks on raw data ---
    t_check_freshness = PythonOperator(
        task_id="check_raw_freshness",
        python_callable=check_raw_freshness,
    )
    t_check_raw_count = PythonOperator(
        task_id="check_raw_row_count",
        python_callable=check_raw_row_count,
    )

    # --- Staging loads (independent, can run in parallel with SequentialExecutor
    #     they run sequentially, but the DAG expresses they CAN be parallel) ---
    t_stg_footfall = PythonOperator(
        task_id="load_staging_footfall",
        python_callable=load_staging_footfall,
    )
    t_stg_mess = PythonOperator(
        task_id="load_staging_mess_feedback",
        python_callable=load_staging_mess_feedback,
    )
    t_stg_reg = PythonOperator(
        task_id="load_staging_event_registration",
        python_callable=load_staging_event_registration,
    )

    # --- Staging completeness check ---
    t_check_staging = PythonOperator(
        task_id="check_staging_completeness",
        python_callable=check_staging_completeness,
    )

    # --- Dimensions ---
    t_dims = PythonOperator(
        task_id="refresh_dimensions",
        python_callable=refresh_dimensions,
    )

    # --- Fact tables ---
    t_fact_footfall = PythonOperator(
        task_id="rebuild_fact_footfall",
        python_callable=rebuild_fact_footfall,
    )
    t_fact_mess = PythonOperator(
        task_id="rebuild_fact_mess",
        python_callable=rebuild_fact_mess,
    )
    t_fact_reg = PythonOperator(
        task_id="rebuild_fact_registrations",
        python_callable=rebuild_fact_registrations,
    )

    # --- Final quality gate ---
    t_check_marts = PythonOperator(
        task_id="check_marts_not_empty",
        python_callable=check_marts_not_empty,
    )

    # --- Dependencies ---
    # Quality checks gate the staging loads
    [t_check_freshness, t_check_raw_count] >> t_stg_footfall
    [t_check_freshness, t_check_raw_count] >> t_stg_mess
    [t_check_freshness, t_check_raw_count] >> t_stg_reg

    # Staging completeness check after all staging loads
    [t_stg_footfall, t_stg_mess, t_stg_reg] >> t_check_staging

    # Dimensions after staging (they read from staging)
    t_check_staging >> t_dims

    # Facts after dimensions (they join on dim tables)
    t_dims >> t_fact_footfall
    t_dims >> t_fact_mess
    t_dims >> t_fact_reg

    # Final check after all facts
    [t_fact_footfall, t_fact_mess, t_fact_reg] >> t_check_marts
