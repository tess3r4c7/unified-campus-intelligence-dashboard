-- Runs once, when the Postgres volume is first created
-- (docker-entrypoint-initdb.d). To re-run: docker compose down -v

-- Medallion-style layers:
--   raw     : validated events exactly as received, append-only
--   staging : typed, cleaned, one table per event type   (Week 2)
--   marts   : star schema + aggregates for the dashboard (Week 2)
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

-- The campus is in India: every session on this database buckets timestamps
-- (event_ts::date, extract(hour ...)) in IST, not the container's UTC.
-- Without this, "library traffic at 21:00" would show up as hour 15.
-- timestamptz values are still stored as absolute instants; only display and
-- date/hour extraction change. Applies to sessions opened after this runs.
ALTER DATABASE campus SET timezone TO 'Asia/Kolkata';

CREATE TABLE IF NOT EXISTS raw.events (
    event_id        uuid        PRIMARY KEY,         -- dedup key: ON CONFLICT DO NOTHING
    event_type      text        NOT NULL,
    schema_version  smallint    NOT NULL,
    event_ts        timestamptz NOT NULL,            -- when it happened (producer clock)
    source          text        NOT NULL,            -- 'simulator' for all simulated data
    payload         jsonb       NOT NULL,            -- type-specific fields, unchanged
    kafka_topic     text        NOT NULL,            -- lineage: where this row came from
    kafka_partition integer     NOT NULL,
    kafka_offset    bigint      NOT NULL,
    kafka_ts        timestamptz,                     -- when the broker received it
    ingested_at     timestamptz NOT NULL DEFAULT clock_timestamp()  -- when we wrote it
);

-- Week 2 incremental loads read "everything ingested since the last run".
CREATE INDEX IF NOT EXISTS events_ingested_at_idx ON raw.events (ingested_at);
