-- Week 2: typed staging tables + star schema marts + incremental aggregates
-- Depends on: 001_raw.sql (raw.events must exist)
-- Applied by: Airflow DAG or manually via psql

-- ============================================================
-- STAGING: one typed table per event type, extracted from JSONB
-- ============================================================

-- Footfall: every sensor tick at a location
CREATE TABLE IF NOT EXISTS staging.footfall (
    event_id        uuid        PRIMARY KEY REFERENCES raw.events(event_id),
    event_ts        timestamptz NOT NULL,
    location        text        NOT NULL,
    direction       text        NOT NULL CHECK (direction IN ('in', 'out')),
    count           integer     NOT NULL CHECK (count >= 1),
    ingested_at     timestamptz NOT NULL   -- from raw.events, for incremental loads
);
CREATE INDEX IF NOT EXISTS footfall_event_ts_idx ON staging.footfall (event_ts);

-- Mess feedback: one rating per student per meal
CREATE TABLE IF NOT EXISTS staging.mess_feedback (
    event_id        uuid        PRIMARY KEY REFERENCES raw.events(event_id),
    event_ts        timestamptz NOT NULL,
    hostel          text        NOT NULL,
    meal            text        NOT NULL CHECK (meal IN ('breakfast', 'lunch', 'snacks', 'dinner')),
    rating          smallint    NOT NULL CHECK (rating BETWEEN 1 AND 5),
    comment         text,
    ingested_at     timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS mess_feedback_event_ts_idx ON staging.mess_feedback (event_ts);

-- Event registrations: students signing up / cancelling
CREATE TABLE IF NOT EXISTS staging.event_registration (
    event_id            uuid        PRIMARY KEY REFERENCES raw.events(event_id),
    event_ts            timestamptz NOT NULL,
    campus_event_id     text        NOT NULL,
    campus_event_name   text        NOT NULL,
    student_hash        text        NOT NULL,
    action              text        NOT NULL CHECK (action IN ('register', 'cancel')),
    ingested_at         timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS event_reg_event_ts_idx ON staging.event_registration (event_ts);

-- ============================================================
-- MARTS: star schema dimensions + fact/aggregate tables
-- ============================================================

-- Dimension: locations (slowly changing, seeded from data)
CREATE TABLE IF NOT EXISTS marts.dim_location (
    location_id     serial      PRIMARY KEY,
    location_name   text        UNIQUE NOT NULL
);

-- Dimension: hostels
CREATE TABLE IF NOT EXISTS marts.dim_hostel (
    hostel_id       serial      PRIMARY KEY,
    hostel_name     text        UNIQUE NOT NULL
);

-- Dimension: campus events (workshops, talks, etc.)
CREATE TABLE IF NOT EXISTS marts.dim_campus_event (
    campus_event_id     text    PRIMARY KEY,
    campus_event_name   text    NOT NULL
);

-- Dimension: date (pre-populated or built on the fly)
CREATE TABLE IF NOT EXISTS marts.dim_date (
    date_key        date        PRIMARY KEY,
    year            smallint    NOT NULL,
    month           smallint    NOT NULL,
    day             smallint    NOT NULL,
    day_of_week     smallint    NOT NULL,    -- 0=Mon, 6=Sun (ISO)
    week_of_year    smallint    NOT NULL,
    is_weekend      boolean     NOT NULL
);

-- Fact: hourly footfall aggregates
CREATE TABLE IF NOT EXISTS marts.fact_footfall_hourly (
    location_id     integer     NOT NULL REFERENCES marts.dim_location(location_id),
    date_key        date        NOT NULL REFERENCES marts.dim_date(date_key),
    hour            smallint    NOT NULL CHECK (hour BETWEEN 0 AND 23),
    total_in        integer     NOT NULL DEFAULT 0,
    total_out       integer     NOT NULL DEFAULT 0,
    net_flow        integer     NOT NULL DEFAULT 0,  -- in - out
    reading_count   integer     NOT NULL DEFAULT 0,  -- number of sensor ticks
    PRIMARY KEY (location_id, date_key, hour)
);

-- Fact: daily mess rating aggregates
CREATE TABLE IF NOT EXISTS marts.fact_mess_daily (
    hostel_id       integer     NOT NULL REFERENCES marts.dim_hostel(hostel_id),
    date_key        date        NOT NULL REFERENCES marts.dim_date(date_key),
    meal            text        NOT NULL CHECK (meal IN ('breakfast', 'lunch', 'snacks', 'dinner')),
    avg_rating      numeric(3,2) NOT NULL,
    rating_count    integer     NOT NULL DEFAULT 0,
    min_rating      smallint    NOT NULL,
    max_rating      smallint    NOT NULL,
    PRIMARY KEY (hostel_id, date_key, meal)
);

-- Fact: event registration counts
CREATE TABLE IF NOT EXISTS marts.fact_event_registrations (
    campus_event_id text        NOT NULL REFERENCES marts.dim_campus_event(campus_event_id),
    date_key        date        NOT NULL REFERENCES marts.dim_date(date_key),
    registrations   integer     NOT NULL DEFAULT 0,
    cancellations   integer     NOT NULL DEFAULT 0,
    net_signups     integer     NOT NULL DEFAULT 0,
    PRIMARY KEY (campus_event_id, date_key)
);

-- Watermark table: tracks the last ingested_at processed per table.
-- Incremental loads read: WHERE ingested_at > last_watermark AND ingested_at <= current_watermark
-- This makes loads idempotent: re-running with the same watermark is a no-op (ON CONFLICT).
CREATE TABLE IF NOT EXISTS staging.watermarks (
    table_name      text        PRIMARY KEY,
    last_watermark  timestamptz NOT NULL DEFAULT '1970-01-01T00:00:00Z'
);

-- Seed watermarks for each staging table
INSERT INTO staging.watermarks (table_name) VALUES
    ('staging.footfall'),
    ('staging.mess_feedback'),
    ('staging.event_registration')
ON CONFLICT DO NOTHING;
