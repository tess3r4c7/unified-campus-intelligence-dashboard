"""Shared test setup.

If a Postgres warehouse is reachable but raw.events is empty (e.g. the fresh
Postgres service container in GitHub Actions), seed it with a small simulated
backfill written straight into raw.events (bypassing Kafka) and run the
raw -> staging -> marts functions once, so the integration tests have data.
If Postgres isn't reachable, the DB tests skip themselves.
"""
from datetime import datetime

import psycopg
import pytest
from psycopg.types.json import Jsonb

from campus_pipeline import config
from campus_pipeline.schemas import validate_event
from campus_pipeline.simulator import IST, BackfillProfile, generate

SEED_EVENTS = 5000

PIPELINE = [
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
]


@pytest.fixture(scope="session", autouse=True)
def seed_empty_warehouse():
    try:
        conn = psycopg.connect(config.POSTGRES_DSN, connect_timeout=3)
    except psycopg.OperationalError:
        yield
        return
    with conn:
        if conn.execute("SELECT count(*) FROM raw.events").fetchone()[0] == 0:
            import json

            profile = BackfillProfile(days=3, anomalies=4, seed=7, now=datetime.now(IST))
            rows = []
            for i, (label, _key, value) in enumerate(generate(seed=7, profile=profile)):
                if len(rows) >= SEED_EVENTS:
                    break
                if label != "valid":
                    continue
                obj = json.loads(value)
                e = validate_event(obj)
                rows.append((e.event_id, e.event_type, e.schema_version, e.event_ts, e.source,
                             Jsonb(obj["payload"]), "seed", 0, i))
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO raw.events (event_id, event_type, schema_version, event_ts, source, payload,"
                    " kafka_topic, kafka_partition, kafka_offset, kafka_ts)"
                    " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, now()) ON CONFLICT DO NOTHING",
                    rows,
                )
            conn.commit()
            for fn in PIPELINE:
                conn.execute(f"SELECT * FROM {fn}")
            conn.commit()
    yield
