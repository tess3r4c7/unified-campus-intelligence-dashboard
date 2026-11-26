-- Week 4: ML output table. Created here (at DB init) instead of lazily from
-- Python, so readers never race a CREATE TABLE and the schema is versioned
-- with the rest of the warehouse.
-- Grain: one row per (location, date, hour), same as fact_footfall_hourly.
CREATE TABLE IF NOT EXISTS marts.fact_footfall_anomalies (
    location_id     integer      NOT NULL REFERENCES marts.dim_location(location_id),
    date_key        date         NOT NULL REFERENCES marts.dim_date(date_key),
    hour            smallint     NOT NULL CHECK (hour BETWEEN 0 AND 23),
    total_in        integer      NOT NULL,
    total_out       integer      NOT NULL,
    net_flow        integer      NOT NULL,
    reading_count   integer      NOT NULL,
    expected_in     numeric(10,1) NOT NULL,   -- seasonal baseline: median for this location/hour/day-type
    z_score         numeric(8,2) NOT NULL,    -- robust z of total_in vs that baseline
    anomaly_score   numeric(8,4) NOT NULL,    -- IsolationForest decision_function (lower = stranger)
    is_anomaly      boolean      NOT NULL,
    anomaly_reason  text         NOT NULL,
    scored_at       timestamptz  NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (location_id, date_key, hour)
);
