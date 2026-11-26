"""Tests for Week 2 batch transforms, star-schema invariants, and DAG structure.

Includes:
  1. Offline tests verifying the Airflow DAG script (`campus_daily_transform.py`)
     and standalone runner (`run_pipeline.py`) define all required tasks and quality gates.
  2. Live database integration tests verifying staging completeness, watermark idempotency,
     dimension foreign-key coverage, and fact table mathematical invariants against Postgres.
"""
import ast
from pathlib import Path

import psycopg
import pytest

from campus_pipeline import config

ROOT_DIR = Path(__file__).resolve().parents[2]
DAG_PATH = ROOT_DIR / "orchestration" / "dags" / "campus_daily_transform.py"
RUNNER_PATH = ROOT_DIR / "orchestration" / "run_pipeline.py"


def _pg_conn():
    try:
        return psycopg.connect(config.POSTGRES_DSN, connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("Postgres warehouse not running on localhost:5433")


def test_dag_file_defines_all_11_tasks():
    """Verify the Airflow DAG file parses cleanly and defines all 11 expected task_ids."""
    source = DAG_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(DAG_PATH))

    task_ids = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            for kw in node.keywords:
                if kw.arg == "task_id" and isinstance(kw.value, ast.Constant):
                    task_ids.add(kw.value.value)

    expected = {
        "check_raw_freshness",
        "check_raw_row_count",
        "load_staging_footfall",
        "load_staging_mess_feedback",
        "load_staging_event_registration",
        "check_staging_completeness",
        "refresh_dimensions",
        "rebuild_fact_footfall",
        "rebuild_fact_mess",
        "rebuild_fact_registrations",
        "check_marts_not_empty",
    }
    assert task_ids == expected


def test_standalone_runner_parses_cleanly():
    """Verify orchestration/run_pipeline.py is valid Python and exposes main()."""
    source = RUNNER_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(RUNNER_PATH))
    func_names = {n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)}
    assert {"main", "run_sql_scalar", "run_sql_function"}.issubset(func_names)


def test_staging_completeness_and_watermark_idempotency():
    """Verify staging row counts equal raw.events up to watermark and re-running loads 0 rows.

    Runs in one REPEATABLE READ transaction: both passes see the same snapshot of
    raw.events and the same now(), so the test is deterministic even while the
    streaming consumer keeps inserting rows in the background.
    """
    with _pg_conn() as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        cur = conn.cursor()
        # Hold a brief SHARE lock (~40 ms) so background streaming consumers pause
        # writes while we assert two-pass watermark idempotency and exact row counts.
        cur.execute("LOCK TABLE raw.events IN SHARE MODE")
        # 1st pass: ensure any newly arrived raw.events are loaded and watermarks are current
        for fn in [
            "staging.load_footfall()",
            "staging.load_mess_feedback()",
            "staging.load_event_registration()",
            "marts.refresh_dim_date()",
            "marts.refresh_dim_location()",
            "marts.refresh_dim_hostel()",
            "marts.refresh_dim_campus_event()",
            "marts.rebuild_fact_footfall_hourly()",
            "marts.rebuild_fact_mess_daily()",
            "marts.rebuild_fact_event_registrations()",
        ]:
            cur.execute(f"SELECT * FROM {fn}")
        # (no commit here: pass 2 must run in the same snapshot; the with-block commits at the end)

        # 2nd pass: re-running the staging functions at the current watermark must be a no-op (loaded = 0)
        for fn in [
            "staging.load_footfall()",
            "staging.load_mess_feedback()",
            "staging.load_event_registration()",
        ]:
            cur.execute(f"SELECT loaded, new_watermark FROM {fn}")
            loaded, wm = cur.fetchone()
            assert loaded == 0, f"{fn} inserted {loaded} rows on idempotent re-run"
            assert wm is not None

        # Staging total must match raw.events bounded by watermark
        cur.execute(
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
        raw_bounded = cur.fetchone()[0]

        cur.execute(
            "SELECT (SELECT count(*) FROM staging.footfall) + "
            "(SELECT count(*) FROM staging.mess_feedback) + "
            "(SELECT count(*) FROM staging.event_registration)"
        )
        stg_total = cur.fetchone()[0]

        assert stg_total == raw_bounded
        assert stg_total > 0


def test_star_schema_dimensions_populated():
    """Verify all 4 dimension tables are populated and cover all staging dates."""
    with _pg_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM marts.dim_location")
        assert cur.fetchone()[0] == 6

        cur.execute("SELECT count(*) FROM marts.dim_hostel")
        assert cur.fetchone()[0] == 6

        cur.execute("SELECT count(*) FROM marts.dim_campus_event")
        assert cur.fetchone()[0] == 4

        # Every distinct date in all 3 staging tables must exist in marts.dim_date
        cur.execute(
            "SELECT count(*) FROM ("
            "  SELECT DISTINCT event_ts::date AS d FROM staging.footfall "
            "  UNION "
            "  SELECT DISTINCT event_ts::date AS d FROM staging.mess_feedback "
            "  UNION "
            "  SELECT DISTINCT event_ts::date AS d FROM staging.event_registration"
            ") s LEFT JOIN marts.dim_date dd ON dd.date_key = s.d "
            "WHERE dd.date_key IS NULL"
        )
        missing_dates = cur.fetchone()[0]
        assert missing_dates == 0


def test_fact_table_mathematical_invariants():
    """Verify fact aggregates match staging totals and obey internal arithmetic constraints."""
    with _pg_conn() as conn, conn.cursor() as cur:
        # 1. Footfall facts: sum(reading_count) == count(staging.footfall), and net_flow == total_in - total_out
        cur.execute("SELECT count(*) FROM staging.footfall")
        stg_ff_count = cur.fetchone()[0]

        cur.execute(
            "SELECT coalesce(sum(reading_count), 0), "
            "       count(*) FILTER (WHERE net_flow != total_in - total_out) "
            "  FROM marts.fact_footfall_hourly"
        )
        fact_ff_readings, bad_net_flow = cur.fetchone()
        assert fact_ff_readings == stg_ff_count
        assert bad_net_flow == 0

        # 2. Mess facts: sum(rating_count) == count(staging.mess_feedback), and min <= avg <= max
        cur.execute("SELECT count(*) FROM staging.mess_feedback")
        stg_mess_count = cur.fetchone()[0]

        cur.execute(
            "SELECT coalesce(sum(rating_count), 0), "
            "       count(*) FILTER (WHERE avg_rating < min_rating OR avg_rating > max_rating) "
            "  FROM marts.fact_mess_daily"
        )
        fact_mess_ratings, bad_ratings = cur.fetchone()
        assert fact_mess_ratings == stg_mess_count
        assert bad_ratings == 0

        # 3. Event registration facts: sum(registrations + cancellations) == count(staging.event_registration)
        cur.execute("SELECT count(*) FROM staging.event_registration")
        stg_reg_count = cur.fetchone()[0]

        cur.execute(
            "SELECT coalesce(sum(registrations + cancellations), 0), "
            "       count(*) FILTER (WHERE net_signups != registrations - cancellations) "
            "  FROM marts.fact_event_registrations"
        )
        fact_reg_events, bad_signups = cur.fetchone()
        assert fact_reg_events == stg_reg_count
        assert bad_signups == 0
