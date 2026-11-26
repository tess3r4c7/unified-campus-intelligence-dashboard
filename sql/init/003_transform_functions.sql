-- Incremental load functions for the Airflow DAG.
-- Each function reads new rows from raw.events (using the watermark) and
-- upserts them into staging/marts tables. They are idempotent: re-running
-- with the same data produces the same result (ON CONFLICT / upsert).
--
-- Usage: SELECT * FROM staging.load_footfall();  -- called by Airflow daily
--
-- WHY staging.safe_watermark_ceiling() EXISTS (commit-visibility guard)
-- ingested_at is stamped by clock_timestamp() when a consumer INSERTs a row,
-- BEFORE the batch transaction COMMITs. With concurrent writers, transaction A
-- (started at .100) can commit slightly after transaction B (started at .200).
-- If a staging load ran in between without a guard, it would advance the
-- watermark to .200 and permanently skip A's rows once A commits.
--
-- Capping wm_new just before the earliest xact_start of any active write
-- transaction (pg_stat_activity.backend_xid IS NOT NULL) guarantees we never
-- advance past an in-flight batch, while adding ZERO artificial delay when no
-- writer transaction is open (e.g. right after a burst benchmark completes).

DROP FUNCTION IF EXISTS staging.load_footfall(interval);
DROP FUNCTION IF EXISTS staging.load_mess_feedback(interval);
DROP FUNCTION IF EXISTS staging.load_event_registration(interval);

CREATE OR REPLACE FUNCTION staging.safe_watermark_ceiling()
RETURNS timestamptz AS $$
    SELECT coalesce(
        min(xact_start) - interval '1 microsecond',
        'infinity'::timestamptz
    )
    FROM pg_stat_activity
    WHERE datname = current_database()
      AND pid <> pg_backend_pid()
      AND backend_xid IS NOT NULL;
$$ LANGUAGE sql;

-- ============================================================
-- STAGING LOADERS: raw.events → staging.*
-- ============================================================

CREATE OR REPLACE FUNCTION staging.load_footfall()
RETURNS TABLE(loaded bigint, new_watermark timestamptz) AS $$
DECLARE
    wm_old timestamptz;
    wm_new timestamptz;
    cnt    bigint;
BEGIN
    -- Read the current watermark
    SELECT last_watermark INTO wm_old
      FROM staging.watermarks WHERE table_name = 'staging.footfall';

    -- New watermark = latest ingested_at in raw, capped before any active writer
    SELECT max(ingested_at) INTO wm_new FROM raw.events;
    IF wm_new IS NULL THEN                                -- raw.events is empty
        RETURN QUERY SELECT 0::bigint, wm_old;
        RETURN;
    END IF;
    wm_new := least(wm_new, staging.safe_watermark_ceiling());
    IF wm_new <= wm_old THEN                              -- nothing safely new yet
        RETURN QUERY SELECT 0::bigint, wm_old;
        RETURN;
    END IF;

    -- Incremental extract + load
    INSERT INTO staging.footfall (event_id, event_ts, location, direction, count, ingested_at)
    SELECT event_id, event_ts,
           payload->>'location',
           payload->>'direction',
           (payload->>'count')::integer,
           ingested_at
      FROM raw.events
     WHERE event_type = 'footfall'
       AND ingested_at > wm_old
       AND ingested_at <= wm_new
    ON CONFLICT (event_id) DO NOTHING;

    GET DIAGNOSTICS cnt = ROW_COUNT;

    -- Advance the watermark
    UPDATE staging.watermarks
       SET last_watermark = wm_new
     WHERE table_name = 'staging.footfall';

    RETURN QUERY SELECT cnt, wm_new;
END;
$$ LANGUAGE plpgsql;


CREATE OR REPLACE FUNCTION staging.load_mess_feedback()
RETURNS TABLE(loaded bigint, new_watermark timestamptz) AS $$
DECLARE
    wm_old timestamptz;
    wm_new timestamptz;
    cnt    bigint;
BEGIN
    SELECT last_watermark INTO wm_old
      FROM staging.watermarks WHERE table_name = 'staging.mess_feedback';

    SELECT max(ingested_at) INTO wm_new FROM raw.events;
    IF wm_new IS NULL THEN                                -- raw.events is empty
        RETURN QUERY SELECT 0::bigint, wm_old;
        RETURN;
    END IF;
    wm_new := least(wm_new, staging.safe_watermark_ceiling());
    IF wm_new <= wm_old THEN                              -- nothing safely new yet
        RETURN QUERY SELECT 0::bigint, wm_old;
        RETURN;
    END IF;

    INSERT INTO staging.mess_feedback (event_id, event_ts, hostel, meal, rating, comment, ingested_at)
    SELECT event_id, event_ts,
           payload->>'hostel',
           payload->>'meal',
           (payload->>'rating')::smallint,
           payload->>'comment',
           ingested_at
      FROM raw.events
     WHERE event_type = 'mess_feedback'
       AND ingested_at > wm_old
       AND ingested_at <= wm_new
    ON CONFLICT (event_id) DO NOTHING;

    GET DIAGNOSTICS cnt = ROW_COUNT;

    UPDATE staging.watermarks
       SET last_watermark = wm_new
     WHERE table_name = 'staging.mess_feedback';

    RETURN QUERY SELECT cnt, wm_new;
END;
$$ LANGUAGE plpgsql;


CREATE OR REPLACE FUNCTION staging.load_event_registration()
RETURNS TABLE(loaded bigint, new_watermark timestamptz) AS $$
DECLARE
    wm_old timestamptz;
    wm_new timestamptz;
    cnt    bigint;
BEGIN
    SELECT last_watermark INTO wm_old
      FROM staging.watermarks WHERE table_name = 'staging.event_registration';

    SELECT max(ingested_at) INTO wm_new FROM raw.events;
    IF wm_new IS NULL THEN                                -- raw.events is empty
        RETURN QUERY SELECT 0::bigint, wm_old;
        RETURN;
    END IF;
    wm_new := least(wm_new, staging.safe_watermark_ceiling());
    IF wm_new <= wm_old THEN                              -- nothing safely new yet
        RETURN QUERY SELECT 0::bigint, wm_old;
        RETURN;
    END IF;

    INSERT INTO staging.event_registration
        (event_id, event_ts, campus_event_id, campus_event_name, student_hash, action, ingested_at)
    SELECT event_id, event_ts,
           payload->>'campus_event_id',
           payload->>'campus_event_name',
           payload->>'student_hash',
           payload->>'action',
           ingested_at
      FROM raw.events
     WHERE event_type = 'event_registration'
       AND ingested_at > wm_old
       AND ingested_at <= wm_new
    ON CONFLICT (event_id) DO NOTHING;

    GET DIAGNOSTICS cnt = ROW_COUNT;

    UPDATE staging.watermarks
       SET last_watermark = wm_new
     WHERE table_name = 'staging.event_registration';

    RETURN QUERY SELECT cnt, wm_new;
END;
$$ LANGUAGE plpgsql;


-- ============================================================
-- MARTS BUILDERS: staging.* → marts.*
-- These are full rebuilds (TRUNCATE + INSERT), which is fine for
-- the data sizes here. For a huge table you'd make them incremental.
-- ============================================================

-- Populate dim_date from the range of event_ts across all staging tables
CREATE OR REPLACE FUNCTION marts.refresh_dim_date()
RETURNS bigint AS $$
DECLARE cnt bigint;
BEGIN
    INSERT INTO marts.dim_date (date_key, year, month, day, day_of_week, week_of_year, is_weekend)
    SELECT d::date,
           extract(year FROM d)::smallint,
           extract(month FROM d)::smallint,
           extract(day FROM d)::smallint,
           extract(isodow FROM d)::smallint - 1,  -- 0=Mon
           extract(week FROM d)::smallint,
           extract(isodow FROM d) IN (6, 7)
      FROM generate_series(
               least(
                   (SELECT min(event_ts)::date FROM staging.footfall),
                   (SELECT min(event_ts)::date FROM staging.mess_feedback),
                   (SELECT min(event_ts)::date FROM staging.event_registration)
               ),
               greatest(
                   (SELECT max(event_ts)::date FROM staging.footfall),
                   (SELECT max(event_ts)::date FROM staging.mess_feedback),
                   (SELECT max(event_ts)::date FROM staging.event_registration),
                   CURRENT_DATE
               ),
               '1 day'::interval
           ) AS d
    ON CONFLICT (date_key) DO NOTHING;

    GET DIAGNOSTICS cnt = ROW_COUNT;
    RETURN cnt;
END;
$$ LANGUAGE plpgsql;


-- Populate dim_location from staging data
CREATE OR REPLACE FUNCTION marts.refresh_dim_location()
RETURNS bigint AS $$
DECLARE cnt bigint;
BEGIN
    INSERT INTO marts.dim_location (location_name)
    SELECT DISTINCT location FROM staging.footfall
    ON CONFLICT (location_name) DO NOTHING;
    GET DIAGNOSTICS cnt = ROW_COUNT;
    RETURN cnt;
END;
$$ LANGUAGE plpgsql;


-- Populate dim_hostel
CREATE OR REPLACE FUNCTION marts.refresh_dim_hostel()
RETURNS bigint AS $$
DECLARE cnt bigint;
BEGIN
    INSERT INTO marts.dim_hostel (hostel_name)
    SELECT DISTINCT hostel FROM staging.mess_feedback
    ON CONFLICT (hostel_name) DO NOTHING;
    GET DIAGNOSTICS cnt = ROW_COUNT;
    RETURN cnt;
END;
$$ LANGUAGE plpgsql;


-- Populate dim_campus_event
CREATE OR REPLACE FUNCTION marts.refresh_dim_campus_event()
RETURNS bigint AS $$
DECLARE cnt bigint;
BEGIN
    INSERT INTO marts.dim_campus_event (campus_event_id, campus_event_name)
    SELECT DISTINCT ON (campus_event_id)
           campus_event_id, campus_event_name
      FROM staging.event_registration
    ON CONFLICT (campus_event_id) DO UPDATE
       SET campus_event_name = EXCLUDED.campus_event_name;
    GET DIAGNOSTICS cnt = ROW_COUNT;
    RETURN cnt;
END;
$$ LANGUAGE plpgsql;


-- Rebuild hourly footfall aggregates (full rebuild, idempotent)
CREATE OR REPLACE FUNCTION marts.rebuild_fact_footfall_hourly()
RETURNS bigint AS $$
DECLARE cnt bigint;
BEGIN
    TRUNCATE marts.fact_footfall_hourly;

    INSERT INTO marts.fact_footfall_hourly
        (location_id, date_key, hour, total_in, total_out, net_flow, reading_count)
    SELECT dl.location_id,
           f.event_ts::date,
           extract(hour FROM f.event_ts)::smallint,
           sum(CASE WHEN f.direction = 'in'  THEN f.count ELSE 0 END),
           sum(CASE WHEN f.direction = 'out' THEN f.count ELSE 0 END),
           sum(CASE WHEN f.direction = 'in'  THEN f.count ELSE -f.count END),
           count(*)::integer
      FROM staging.footfall f
      JOIN marts.dim_location dl ON dl.location_name = f.location
     GROUP BY dl.location_id, f.event_ts::date, extract(hour FROM f.event_ts)
    ON CONFLICT (location_id, date_key, hour) DO UPDATE SET
        total_in      = EXCLUDED.total_in,
        total_out     = EXCLUDED.total_out,
        net_flow      = EXCLUDED.net_flow,
        reading_count = EXCLUDED.reading_count;

    GET DIAGNOSTICS cnt = ROW_COUNT;
    RETURN cnt;
END;
$$ LANGUAGE plpgsql;


-- Rebuild daily mess rating aggregates
CREATE OR REPLACE FUNCTION marts.rebuild_fact_mess_daily()
RETURNS bigint AS $$
DECLARE cnt bigint;
BEGIN
    TRUNCATE marts.fact_mess_daily;

    INSERT INTO marts.fact_mess_daily
        (hostel_id, date_key, meal, avg_rating, rating_count, min_rating, max_rating)
    SELECT dh.hostel_id,
           m.event_ts::date,
           m.meal,
           round(avg(m.rating), 2),
           count(*)::integer,
           min(m.rating),
           max(m.rating)
      FROM staging.mess_feedback m
      JOIN marts.dim_hostel dh ON dh.hostel_name = m.hostel
     GROUP BY dh.hostel_id, m.event_ts::date, m.meal
    ON CONFLICT (hostel_id, date_key, meal) DO UPDATE SET
        avg_rating   = EXCLUDED.avg_rating,
        rating_count = EXCLUDED.rating_count,
        min_rating   = EXCLUDED.min_rating,
        max_rating   = EXCLUDED.max_rating;

    GET DIAGNOSTICS cnt = ROW_COUNT;
    RETURN cnt;
END;
$$ LANGUAGE plpgsql;


-- Rebuild event registration counts
CREATE OR REPLACE FUNCTION marts.rebuild_fact_event_registrations()
RETURNS bigint AS $$
DECLARE cnt bigint;
BEGIN
    TRUNCATE marts.fact_event_registrations;

    INSERT INTO marts.fact_event_registrations
        (campus_event_id, date_key, registrations, cancellations, net_signups)
    SELECT e.campus_event_id,
           e.event_ts::date,
           count(*) FILTER (WHERE e.action = 'register'),
           count(*) FILTER (WHERE e.action = 'cancel'),
           count(*) FILTER (WHERE e.action = 'register') -
               count(*) FILTER (WHERE e.action = 'cancel')
      FROM staging.event_registration e
     GROUP BY e.campus_event_id, e.event_ts::date
    ON CONFLICT (campus_event_id, date_key) DO UPDATE SET
        registrations = EXCLUDED.registrations,
        cancellations = EXCLUDED.cancellations,
        net_signups   = EXCLUDED.net_signups;

    GET DIAGNOSTICS cnt = ROW_COUNT;
    RETURN cnt;
END;
$$ LANGUAGE plpgsql;
