# 03 — Week 2: Batch Transforms, Medallion Modeling & Airflow Orchestration

> **Status:** Completed and verified end-to-end on local Docker + host runner.
> **All data is SIMULATED.** Every source event originates from `simulator.py` with `simulated: true`. All execution times, row counts, and idempotency proofs below are from real runs on this machine.

---

## 1. Plain English Explanation

In Week 1, our streaming consumer dumped validated JSON events into a single table (`raw.events`). While `raw.events` is great for fast, append-only ingestion and replayability, it is **terrible for analytics**:
- Every query has to parse text out of a `JSONB` blob (`payload->>'count'`), cast strings to integers on the fly, and scan every event type (`footfall`, `mess_feedback`, `event_registration`) mixed together.
- Dashboards asking for "hourly library footfall over the last 7 days" would repeatedly scan ratusan of thousands of raw sensor ticks on every page refresh.

**Week 2 solves this using a Medallion Warehouse Architecture orchestrated by Apache Airflow:**
1. **Raw Layer (`raw.events` — Bronze):** Immutable, append-only JSONB landing zone written by the Kafka consumer.
2. **Staging Layer (`staging.*` — Silver):** Splits `raw.events` into three strongly-typed, indexed relational tables (`staging.footfall`, `staging.mess_feedback`, `staging.event_registration`). Uses a **watermark table (`staging.watermarks`)** so each run only processes *newly ingested* rows since the previous run.
3. **Marts Layer (`marts.*` — Gold):** A **Kimball Star Schema** with 4 dimension tables (`dim_date`, `dim_location`, `dim_hostel`, `dim_campus_event`) and 3 pre-aggregated fact tables (`fact_footfall_hourly`, `fact_mess_daily`, `fact_event_registrations`).
4. **Orchestration (`campus_daily_transform` DAG):** An Airflow DAG (plus a lightweight host runner `orchestration/run_pipeline.py`) that enforces data quality gates (freshness, volume, completeness) before and after running the transformations.

### End-to-End Data Flow & DAG Topology

```mermaid
flowchart LR
    subgraph Raw ["1. Raw Layer (Bronze)"]
        RAW[("raw.events\nJSONB payload\nindexed on ingested_at")]
    end

    subgraph Quality1 ["2. Pre-Load Circuit Breakers"]
        Q_FRESH["check_raw_freshness\n(latest <= 120 min)"]
        Q_COUNT["check_raw_row_count\n(count >= 100)"]
    end

    subgraph Staging ["3. Staging Layer (Silver — Incremental)"]
        WM[("staging.watermarks\nlast_watermark per table")]
        STG_FF[("staging.footfall\nload_footfall()")]
        STG_MF[("staging.mess_feedback\nload_mess_feedback()")]
        STG_ER[("staging.event_registration\nload_event_registration()")]
    end

    subgraph Quality2 ["4. Completeness Gate"]
        Q_COMP["check_staging_completeness\n(sum(staging) == raw up to watermark)"]
    end

    subgraph Dimensions ["5. Star Schema Dimensions"]
        DIMS["refresh_dimensions\ndim_date | dim_location\ndim_hostel | dim_campus_event"]
    end

    subgraph Facts ["6. Star Schema Facts (Gold)"]
        F_FF[("fact_footfall_hourly\n(location_id, date_key, hour)")]
        F_MF[("fact_mess_daily\n(hostel_id, date_key, meal)")]
        F_ER[("fact_event_registrations\n(campus_event_id, date_key)")]
    end

    subgraph Quality3 ["7. Post-Build Gate"]
        Q_MARTS["check_marts_not_empty\n(all 3 fact tables > 0 rows)"]
    end

    RAW --> Q_FRESH & Q_COUNT
    Q_FRESH & Q_COUNT --> STG_FF & STG_MF & STG_ER
    WM <-.->|"read wm_old /\nupdate wm_new"| STG_FF & STG_MF & STG_ER
    STG_FF & STG_MF & STG_ER --> Q_COMP
    Q_COMP --> DIMS
    DIMS --> F_FF & F_MF & F_ER
    F_FF & F_MF & F_ER --> Q_MARTS
```

### How an Incremental Staging Load Works (Sequence Diagram)

```mermaid
sequenceDiagram
    participant AF as Airflow / Runner
    participant PG as PL/pgSQL Function (staging.load_footfall)
    participant WM as staging.watermarks
    participant RAW as raw.events
    participant STG as staging.footfall

    AF->>PG: SELECT * FROM staging.load_footfall()
    PG->>WM: SELECT last_watermark WHERE table_name = 'staging.footfall' → wm_old
    PG->>RAW: SELECT max(ingested_at) FROM raw.events → wm_new
    PG->>STG: INSERT INTO staging.footfall SELECT ... FROM raw.events<br/>WHERE event_type='footfall' AND ingested_at > wm_old AND ingested_at <= wm_new<br/>ON CONFLICT (event_id) DO NOTHING
    PG->>WM: UPDATE staging.watermarks SET last_watermark = wm_new
    PG-->>AF: Return (loaded_count, wm_new)
    Note over PG,WM: Entire function runs inside a single Postgres transaction.<br/>If INSERT fails, watermark does NOT advance.
```

---

## 2. Deep Architectural Rationale ("Why X and not Y")

| Decision | Chosen (X) | Alternative (Y) | Why X and not Y (Interview Defense) |
|---|---|---|---|
| **Transform Engine** | **In-Database PL/pgSQL Functions** (`003_transform_functions.sql`) | **PySpark / Pandas in Python workers** | Our data already lives in PostgreSQL and is on the order of $10^5$–$10^6$ rows. Pulling 100k rows out of Postgres into Python memory (Pandas) just to group and write them back wastes network bandwidth, serialization CPU, and RAM. Pushing compute down to Postgres (`ELT` instead of `ETL`) uses Postgres's C-level query planner, indexes, and ACID transactions with zero data movement across the network. |
| **Data Modeling** | **Kimball Star Schema** (`dim_*` + `fact_*`) | **One Big Table (OBT) or 3NF Normalized** | **Why not 3NF?** 3NF optimizes for OLTP writes, requiring deep multi-hop joins at read time. **Why not OBT?** OBT duplicates dimension strings (`"Central Library Reading Hall"`) across every aggregated row and cannot cleanly share common dimensions (`dim_date`) across different grain facts (hourly footfall vs. daily mess ratings). A **Star Schema** replaces 30-byte strings with 4-byte integer foreign keys (`location_id`, `hostel_id`) and lets multiple fact tables at different grains conform to a single `dim_date`. |
| **Orchestrator** | **Apache Airflow 2.10** (`SequentialExecutor` standalone + host CLI runner) | **Cron / Prefect / Dagster** | **Why not Cron?** Cron has no task dependency graph (`A >> B`), no automatic retries with backoff, no execution history UI, and no backfill awareness. **Why Airflow over Prefect/Dagster?** Airflow is the industry standard data orchestration tool tested in DE interviews. Using `airflow standalone` inside one container keeps RAM under ~900 MB on a 16 GB laptop, while `orchestration/run_pipeline.py` provides sub-second execution when Docker overhead isn't needed. |
| **Staging Load Strategy** | **Watermark-based Incremental + `ON CONFLICT DO NOTHING`** | **Full `TRUNCATE + INSERT` of Staging** | `raw.events` grows forever. Re-extracting and casting `JSONB` for the entire history of `raw.events` on every run is $O(N)$ where $N$ is total historical events. Tracking `last_watermark` on the indexed `ingested_at` column makes each staging run $O(\Delta N)$ (only new events since the last run), using an index range scan on `events_ingested_at_idx`. |
| **Watermark Column** | **`ingested_at` (Server Arrival Time)** | **`event_ts` (Producer Event Time)** | **Crucial interview trap!** Our simulator injects 2% **late-arriving events** where `event_ts` is up to 48 hours in the past. If we watermarked on `event_ts > last_event_ts`, any late event arriving today with yesterday's `event_ts` would be `< last_event_ts` and **permanently skipped**! By watermarking on `ingested_at` (monotonic database arrival time), every late event is guaranteed to be picked up into `staging.*`, and then bucketed into its true historical `event_ts::date` when rebuilding the `marts.fact_*` tables. |
| **Fact Load Strategy** | **Full Rebuild (`TRUNCATE + INSERT ... ON CONFLICT`)** | **Watermark-only Incremental Fact Update** | Because late events can arrive up to 48 hours late, a newly ingested staging row can change the aggregate total of an hour from *two days ago*. Rebuilding the compact aggregate tables (`181` hourly footfall rows, `73` daily mess rows) from typed, indexed `staging.*` tables takes **< 80 ms** and automatically incorporates late-arriving events into their historical buckets without complex sliding-window state management. |

---

## 3. Simulated vs. Real & Verified Execution Results

### What is Simulated vs. Real
- **Simulated:** The campus events inside `raw.events` (`footfall`, `mess_feedback`, `event_registration`).
- **Real (Built, Tested & Measured):**
  - Full 3-layer Medallion schema (`raw`, `staging`, `marts`) in PostgreSQL 16.
  - 10 idempotent PL/pgSQL stored functions (`3` incremental staging loaders, `4` dimension refreshers, `3` fact builders).
  - Apache Airflow 2.10 container (`airflow-init` + `airflow standalone`) and 11-task DAG (`campus_daily_transform`), plus standalone runner `orchestration/run_pipeline.py`.
  - Real incremental load, no-op replay, watermark-rewind idempotency test, and full clean backfill verification.

### Verified Numbers (Real Runs on 19,593 Raw Events)

| Test Scenario | Command | Staging Rows Loaded (`footfall` / `mess` / `reg`) | Staging Total (`check_staging_completeness`) | Fact Rows (`footfall` / `mess` / `reg`) | Wall-Clock Time |
|---|---|---|---|---|---|
| **1. Incremental Run** (from prior 7,908 watermark to 19,593) | `airflow dags test campus_daily_transform` | `7,045` / `2,893` / `1,747` (`11,685` new) | `19,593 = 19,593` | `181` / `73` / `16` | **1.89 s** (Airflow)<br>**0.25 s** (Host Runner) |
| **2. Immediate Re-run** (same watermark `wm_old == wm_new`) | `python orchestration/run_pipeline.py` | `0` / `0` / `0` | `19,593 = 19,593` | `181` / `73` / `16` | **0.14 s** |
| **3. Watermark Rewind without Truncate** (tests `ON CONFLICT DO NOTHING`) | `python orchestration/run_pipeline.py --reset-watermarks` | `0` / `0` / `0` (all 19,593 skipped by PK) | `19,593 = 19,593` | `181` / `73` / `16` | **0.41 s** |
| **4. Full Clean Backfill** (truncate staging+facts, reset watermarks to `1970-01-01`) | `python orchestration/run_pipeline.py --full-backfill` | `11,809` / `4,834` / `2,950` (`19,593` total) | `19,593 = 19,593` | `181` / `73` / `16` | **0.91 s** |

### Aggregate Invariance Proof (Before vs. After Replay & Backfill)

Across all four runs above, the warehouse aggregates remained bit-for-bit identical:

| Metric | Before Replay | After `--reset-watermarks` | After `--full-backfill` |
|---|---:|---:|---:|
| `staging.footfall` count | 11,809 | 11,809 | **11,809** |
| `staging.mess_feedback` count | 4,834 | 4,834 | **4,834** |
| `staging.event_registration` count | 2,950 | 2,950 | **2,950** |
| `sum(total_in)` in `fact_footfall_hourly` | 78,000 | 78,000 | **78,000** |
| `sum(total_out)` in `fact_footfall_hourly` | 76,037 | 76,037 | **76,037** |
| `avg(avg_rating)` in `fact_mess_daily` | 3.4471 | 3.4471 | **3.4471** |
| `sum(net_signups)` in `fact_event_registrations` | 2,348 | 2,348 | **2,348** |

### Two Subtle Bugs Caught and Fixed During Verification (Great Interview Stories!)

1. **Streaming-vs-Batch Race Condition in `check_staging_completeness`:**
   - *Problem:* Originally, `check_staging_completeness` checked `SELECT count(*) FROM raw.events == sum(staging.*)`. When the streaming consumer is running concurrently with the Airflow DAG, new events arrive in `raw.events` *during* the 1 second between `load_staging_*` reading `max(ingested_at)` and `check_staging_completeness` running, causing a false-positive failure (`raw > staging`).
   - *Fix:* Bounded the raw count query in `check_staging_completeness` by each table's recorded watermark (`WHERE e.ingested_at <= w.last_watermark`). Now the completeness check is 100% deterministic even while live streaming is active.
2. **Late-Event Foreign Key Risk in `marts.refresh_dim_date()`:**
   - *Problem:* Originally, `refresh_dim_date()` generated dates starting from `SELECT min(event_ts)::date FROM staging.footfall`. Because our simulator injects late events up to 48 hours in the past, `staging.mess_feedback` or `staging.event_registration` could contain a late event with a date 1 day earlier than `staging.footfall`, which would violate the `date_key REFERENCES marts.dim_date(date_key)` foreign key during fact rebuild.
   - *Fix:* Updated `refresh_dim_date()` to use `least(min(footfall), min(mess_feedback), min(event_registration))` and `greatest(...)` across all three staging tables.

---

## 4. Complete Important Code Explanation (Memorize for Interviews)

### File 1: [`sql/init/000_create_airflow_db.sql`](../sql/init/000_create_airflow_db.sql)
Creates a separate `airflow` database inside the same Postgres container so we don't waste RAM running a second Postgres container just for Airflow metadata.

```sql
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow') THEN
        PERFORM dblink_exec('dbname=campus', 'CREATE DATABASE airflow OWNER campus');
    END IF;
END
$$;
```
- **Why `dblink_exec` inside `DO $$`?** PostgreSQL does not have `CREATE DATABASE IF NOT EXISTS`, and `CREATE DATABASE` cannot execute inside a transaction block (which `DO $$` implicitly starts). `dblink_exec` opens a separate autonomous connection to run `CREATE DATABASE` only if `pg_database` doesn't already have `'airflow'`.

---

### File 2: [`sql/init/002_staging_marts.sql`](../sql/init/002_staging_marts.sql)
Defines the Silver (`staging.*`) and Gold (`marts.*`) schemas plus `staging.watermarks`.

#### A. Staging Tables (`staging.footfall`, `staging.mess_feedback`, `staging.event_registration`)
```sql
CREATE TABLE IF NOT EXISTS staging.footfall (
    event_id        uuid        PRIMARY KEY REFERENCES raw.events(event_id),
    event_ts        timestamptz NOT NULL,
    location        text        NOT NULL,
    direction       text        NOT NULL CHECK (direction IN ('in', 'out')),
    count           integer     NOT NULL CHECK (count >= 1),
    ingested_at     timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS footfall_event_ts_idx ON staging.footfall (event_ts);
```
- **`event_id uuid PRIMARY KEY REFERENCES raw.events(event_id)`**: Guarantees **idempotency** (`ON CONFLICT DO NOTHING`) and **referential lineage** back to the exact raw event.
- **`CHECK` constraints (`direction IN ('in', 'out')`, `count >= 1`, `rating BETWEEN 1 AND 5`)**: Second line of defense (database-level contract) backing up Week 1's Pydantic validation.
- **`CREATE INDEX ... ON (event_ts)`**: Speeds up date-range scans and `min(event_ts)` / `max(event_ts)` lookups when building mart tables.

#### B. Star Schema Dimensions (`dim_location`, `dim_hostel`, `dim_campus_event`, `dim_date`)
```sql
CREATE TABLE IF NOT EXISTS marts.dim_location (
    location_id     serial      PRIMARY KEY,
    location_name   text        UNIQUE NOT NULL
);
```
- **`location_id serial PRIMARY KEY`**: Auto-incrementing 4-byte integer **surrogate key**. Fact tables store this compact integer instead of repeating `"Central Library Reading Hall"` thousands of times.
- **`location_name text UNIQUE NOT NULL`**: The natural business key. The `UNIQUE` constraint creates a B-tree index and enables idempotent upserts (`ON CONFLICT (location_name) DO NOTHING`).
- **`marts.dim_date`**: Pre-computes calendar attributes (`year`, `month`, `day`, `day_of_week`, `week_of_year`, `is_weekend`) once per date so analytical queries can filter by `WHERE is_weekend = true` via a cheap join without running `EXTRACT(ISODOW FROM ...)` on every row.

#### C. Star Schema Fact Tables (`fact_footfall_hourly`, `fact_mess_daily`, `fact_event_registrations`)
```sql
CREATE TABLE IF NOT EXISTS marts.fact_footfall_hourly (
    location_id     integer     NOT NULL REFERENCES marts.dim_location(location_id),
    date_key        date        NOT NULL REFERENCES marts.dim_date(date_key),
    hour            smallint    NOT NULL CHECK (hour BETWEEN 0 AND 23),
    total_in        integer     NOT NULL DEFAULT 0,
    total_out       integer     NOT NULL DEFAULT 0,
    net_flow        integer     NOT NULL DEFAULT 0,
    reading_count   integer     NOT NULL DEFAULT 0,
    PRIMARY KEY (location_id, date_key, hour)
);
```
- **Grain declaration**: Every fact table in a Kimball Star Schema must have an explicit **grain** (what 1 row represents):
  - `fact_footfall_hourly`: 1 row per `(location_id, date_key, hour)`.
  - `fact_mess_daily`: 1 row per `(hostel_id, date_key, meal)`.
  - `fact_event_registrations`: 1 row per `(campus_event_id, date_key)`.
- **Composite `PRIMARY KEY (location_id, date_key, hour)`**: Automatically creates a composite B-tree index in PostgreSQL that accelerates analytical queries filtering by location and date range (used in Week 3's API benchmark!).

#### D. Watermark Tracking Table (`staging.watermarks`)
```sql
CREATE TABLE IF NOT EXISTS staging.watermarks (
    table_name      text        PRIMARY KEY,
    last_watermark  timestamptz NOT NULL DEFAULT '1970-01-01T00:00:00Z'
);
```
- Stores the high-water mark (`last_watermark`) of `raw.events.ingested_at` processed so far for each of the 3 staging tables. Initialized to Unix epoch (`1970-01-01`) so the very first run loads everything from the beginning.

---

### File 3: [`sql/init/003_transform_functions.sql`](../sql/init/003_transform_functions.sql)
Contains the PL/pgSQL functions called by Airflow.

#### A. Incremental Staging Loader (`staging.load_footfall()`)
```sql
SELECT last_watermark INTO wm_old
  FROM staging.watermarks WHERE table_name = 'staging.footfall';

SELECT max(ingested_at) INTO wm_new FROM raw.events;
```
- Captures the half-open time window `(wm_old, wm_new]`. Why an explicit upper bound `wm_new` instead of just `WHERE ingested_at > wm_old`? Because if new rows arrive in `raw.events` *while* the `INSERT` is running, bounding by `<= wm_new` ensures the watermark we save at the end (`SET last_watermark = wm_new`) matches the exact upper ceiling of rows we just scanned.

```sql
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
```
- **`payload->>'location'`**: Extracts JSON key `'location'` as SQL `text` (whereas `->` would return `jsonb`).
- **`(payload->>'count')::integer`**: Casts extracted text to a 32-bit integer once at staging load time so downstream queries never parse JSON again.
- **`GET DIAGNOSTICS cnt = ROW_COUNT`**: Captures how many rows were actually inserted (excluding `ON CONFLICT` no-ops) and returns `(cnt, wm_new)` to Airflow for logging.

#### B. Dimension Refreshers (`marts.refresh_dim_*`)
```sql
INSERT INTO marts.dim_campus_event (campus_event_id, campus_event_name)
SELECT DISTINCT ON (campus_event_id)
       campus_event_id, campus_event_name
  FROM staging.event_registration
ON CONFLICT (campus_event_id) DO UPDATE
   SET campus_event_name = EXCLUDED.campus_event_name;
```
- **SCD Type 1 (Overwrite)**: `ON CONFLICT (campus_event_id) DO UPDATE SET campus_event_name = EXCLUDED.campus_event_name` updates the event name in place if an organizer fixes a typo, whereas `dim_location` and `dim_hostel` use `ON CONFLICT DO NOTHING` because their names are immutable.

#### C. Fact Builders (`marts.rebuild_fact_*`)
```sql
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
```
- **Conditional Aggregation (`CASE WHEN ...` / `FILTER (WHERE ...)`)**: Computes `total_in`, `total_out`, and `net_flow` in a **single pass** over `staging.footfall` instead of scanning the table three times.
- **Surrogate Key Join**: Joins `staging.footfall` against `marts.dim_location` to replace the string `f.location` with the integer `dl.location_id`.

---

### File 4: [`orchestration/dags/campus_daily_transform.py`](../orchestration/dags/campus_daily_transform.py) & [`orchestration/run_pipeline.py`](../orchestration/run_pipeline.py)

```python
with DAG(
    dag_id="campus_daily_transform",
    default_args={
        "owner": "campus",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=10),
    },
    schedule="30 20 * * *",            # Daily at 02:00 IST (20:30 UTC)
    start_date=datetime(2026, 10, 1),
    catchup=False,                     # Don't spawn 20 historical runs on first deploy
    max_active_runs=1,                 # Prevent concurrent runs from racing on watermarks
) as dag:
```
- **Thin Orchestrator Pattern**: Notice there is **zero Pandas or business logic** inside Python. Every `PythonOperator` simply opens a `psycopg` connection, calls a SQL function or quality query, logs the output, and raises `AirflowFailException` if a quality threshold is violated.
- **Why `AirflowFailException` in quality checks?** Unlike a standard `RuntimeError` (which triggers Airflow to retry the task 2 more times after 2-minute delays), `AirflowFailException` tells Airflow: *"This is a hard data quality failure (e.g., stale data), not a transient network blip — fail immediately without pointless retries."*
- **Task Graph (`>>`)**:
  - `[t_check_freshness, t_check_raw_count] >> [t_stg_footfall, t_stg_mess, t_stg_reg] >> t_check_staging >> t_dims >> [t_fact_footfall, t_fact_mess, t_fact_reg] >> t_check_marts`
  - Expresses fan-out (3 parallel staging loads, 3 parallel fact rebuilds) and fan-in synchronization barriers (`check_staging_completeness` and `refresh_dimensions`).

---

## 5. Comprehensive Interview Q&A (Beginner → Deep System Design)

### Q1 (Beginner): What is the Medallion Architecture (Bronze / Silver / Gold), and how does it map to your database?
**Answer:**
It is a layered data design pattern that progressively refines data quality and structure:
- **Bronze (`raw.events`)**: Stores validated events in their original `JSONB` payload alongside Kafka lineage (`partition`, `offset`, `ingested_at`). It is append-only and never modified, acting as an immutable source of truth so we can always replay or rebuild downstream tables if our business logic changes.
- **Silver (`staging.footfall`, `staging.mess_feedback`, `staging.event_registration`)**: Splits the multiplexed event stream by `event_type`, extracts and casts JSON strings into strict SQL types (`integer`, `smallint`, `timestamptz`), and enforces `CHECK` constraints.
- **Gold (`marts.dim_*` and `marts.fact_*`)**: Organizes the data into a Kimball Star Schema with pre-aggregated metrics (`fact_footfall_hourly`, `fact_mess_daily`, `fact_event_registrations`) optimized for sub-millisecond dashboard queries.

---

### Q2 (Beginner): What is a Star Schema, and why did you use it instead of keeping everything in one big table?
**Answer:**
A Star Schema divides warehouse tables into **Fact tables** (quantitative numeric measurements at a specific grain, like hourly `total_in`, `total_out`) and **Dimension tables** (descriptive attributes like `dim_location`, `dim_hostel`, `dim_date`).
I chose a Star Schema over One Big Table (OBT) for three reasons:
1. **Conformed Dimensions across Different Grains:** Our footfall facts are aggregated **hourly**, while mess feedback and event registrations are aggregated **daily**. A single `dim_date` table cleanly joins to all three fact tables (`date_key`) for cross-domain analysis (e.g., weekend footfall vs. weekend mess ratings).
2. **Storage & Index Efficiency:** Fact tables store compact 4-byte integer surrogate keys (`location_id`, `hostel_id`) instead of repeating variable-length strings on every row, making the primary key B-tree index smaller and faster in RAM.
3. **Slowly Changing Dimension (SCD) Isolation:** If a campus event's title changes (`MARS-WS-01`), updating one row in `dim_campus_event` immediately updates every historical query without rewriting fact rows.

---

### Q3 (Intermediate): Why did you watermark on `ingested_at` instead of `event_ts`?
**Answer:**
Because of **late-arriving data**. In distributed systems, `event_ts` is when the event happened on the sensor, while `ingested_at` is when our consumer wrote it to Postgres. Our simulator injects 2% late events with `event_ts` up to 48 hours in the past (simulating an offline gate sensor uploading buffered data).
- If we tracked `max(event_ts)` as our watermark (`t = 10:00`), and at `10:05` a late event arrived with `event_ts = 08:00`, its `event_ts` would be `< 10:00` and the incremental query `WHERE event_ts > last_watermark` would **silently drop it forever**.
- By watermarking on `ingested_at` (which is generated by `clock_timestamp()` in Postgres and is monotonically increasing with arrival), every newly arrived row is guaranteed to be extracted into `staging.*`. Then, when `marts.rebuild_fact_*` groups by `event_ts::date`, that late event is accurately placed into its true `08:00` historical bucket.

---

### Q4 (Intermediate): Why does `staging.load_footfall()` use both `ingested_at > wm_old` AND `ingested_at <= wm_new` instead of just `ingested_at > wm_old`?
**Answer:**
To prevent a **sliding-ceiling race condition** when the streaming consumer is writing to `raw.events` concurrently.
Suppose `wm_new = max(ingested_at)` is read at `12:00:00.100`, and the `INSERT INTO staging.footfall ... SELECT FROM raw.events` executes at `12:00:00.200`, followed by `UPDATE staging.watermarks SET last_watermark = ...` at `12:00:00.300`.
By explicitly bounding the `SELECT` with `AND ingested_at <= wm_new` and setting `last_watermark = wm_new` inside the same PL/pgSQL transaction, the watermark we persist is guaranteed to match the exact upper boundary of the slice we just loaded.

---

### Q5 (Intermediate): How do you prove your batch pipeline is idempotent? What happens if a task fails mid-way or runs twice?
**Answer:**
I verified idempotency at three levels:
1. **Transaction Atomicity:** In PostgreSQL, every PL/pgSQL function (`staging.load_footfall()`, `marts.rebuild_fact_*()`) executes inside an atomic transaction. If `INSERT INTO staging.footfall` fails mid-way, the `UPDATE staging.watermarks` statement rolls back too, leaving the watermark untouched for Airflow's automatic retry.
2. **Primary Key Deduplication (`ON CONFLICT DO NOTHING`):** Even if someone manually rewinds `staging.watermarks` back to `1970-01-01` (`--reset-watermarks`), re-running the staging load scans all 19,593 raw events and inserts **0 rows** (`elapsed = 0.41 s`) because `event_id` is the primary key of every staging table.
3. **Full Fact Rebuild (`TRUNCATE + INSERT`):** Fact tables are deterministically recomputed from `staging.*`. I proved this by running `--full-backfill` (truncating staging and facts and resetting watermarks to epoch): all 19,593 rows reloaded in `0.91 s` and produced the exact same aggregate sums (`sum_in = 78,000`, `sum_out = 76,037`, `mean_daily_rating = 3.4471`, `net_signups = 2,348`).

---

### Q6 (Deep System Design): Your fact tables currently use `TRUNCATE + INSERT` (full rebuild). At what scale does that break, and how would you redesign it for 1 billion rows?
**Answer:**
At our current campus scale (~100k–1M rows/month), a full rebuild of `fact_footfall_hourly` takes **< 80 ms** because Postgres is aggregating an indexed numeric table into ~720 hourly buckets per month.
However, at **1 billion rows** (e.g., nationwide IoT telemetry), scanning all of `staging.footfall` every day is too slow ($O(N)$ full scan). To make fact builds incremental without breaking late-data handling, I would make three changes:
1. **Lookback Window Upsert (Sliding Window Rebuild):** Since late events arrive within a bounded window (e.g., 48 hours, or 3 days), instead of `TRUNCATE`, only recompute and `INSERT ... ON CONFLICT (location_id, date_key, hour) DO UPDATE` for `WHERE event_ts >= CURRENT_DATE - INTERVAL '3 days'`, or specifically for the distinct `event_ts::date` values present in the newly ingested staging batch:
   ```sql
   WHERE f.event_ts::date IN (
       SELECT DISTINCT event_ts::date FROM staging.footfall
       WHERE ingested_at > wm_old AND ingested_at <= wm_new
   )
   ```
   That way, even if an event arrives 30 days late, we only recompute the exact date partition(s) touched by the new batch!
2. **Table Partitioning:** Partition `raw.events` and `staging.*` by month/week on `event_ts` (and index `ingested_at`) so partition pruning eliminates scanning cold historical partitions.
3. **Zero-Downtime Readers:** In PostgreSQL, `TRUNCATE` acquires an `ACCESS EXCLUSIVE` lock that blocks concurrent `SELECT` queries for a few milliseconds. Using `INSERT ... ON CONFLICT DO UPDATE` (or swapping partitions) allows dashboard readers to query `fact_footfall_hourly` with zero lock contention (`MVCC`).

---

### Q7 (Deep System Design): What are Slowly Changing Dimensions (SCD Types 1, 2, 3), and which one did you implement?
**Answer:**
Slowly Changing Dimensions describe how a data warehouse handles changes to dimension attributes over time (for example, if `"MaRS Robotics Workshop"` is renamed or a hostel changes its capacity):
- **SCD Type 0 (Retain Original):** Never update (`ON CONFLICT DO NOTHING` — used in our `dim_location` and `dim_hostel`).
- **SCD Type 1 (Overwrite):** Overwrite the old value with the new value (`ON CONFLICT (campus_event_id) DO UPDATE SET campus_event_name = EXCLUDED.campus_event_name` — used in our `dim_campus_event`). Simple, no history kept.
- **SCD Type 2 (Add New Row with Validity Range):** Preserve full history by inserting a new row with a new surrogate key, plus `valid_from`, `valid_to`, and `is_current` columns. If we needed to track historical hostel wardens or changing building capacities over semesters so historical facts joined to the capacity that was active *at that time*, we would use SCD Type 2.

---

### Q8 (Deep System Design): Why use `AirflowFailException` in your data quality checks instead of a normal Python `AssertionError` or `ValueError`?
**Answer:**
Our DAG has `retries: 2` and `retry_delay: timedelta(minutes=2)` configured in `default_args` to handle transient infrastructure hiccups (like a momentary Postgres connection drop).
If a quality check raises a normal `AssertionError` or `RuntimeError` because `staging` completeness failed (`stg_count != raw_count`), Airflow treats it as a transient task crash and retries it twice. By raising `AirflowFailException`, we act as a **circuit breaker**: the task transitions immediately to `FAILED` without wasting retries, and downstream tasks (`refresh_dimensions`, `rebuild_fact_*`) are blocked from publishing corrupt or incomplete data to the Gold marts.

---

## 6. Verification Guide (Run & Inspect Yourself)

```powershell
# 1. Ensure Postgres and Airflow are running
docker compose up -d postgres airflow-init airflow

# 2. Run the pipeline via the fast standalone host runner (~0.25s)
.\.venv\Scripts\python orchestration\run_pipeline.py

# 3. Verify idempotency: rewind watermarks to 1970-01-01 WITHOUT truncating staging
#    Result: loaded=0 across all 3 tables (ON CONFLICT DO NOTHING)
.\.venv\Scripts\python orchestration\run_pipeline.py --reset-watermarks

# 4. Verify full backfill: truncate staging & facts, rewind watermarks, and rebuild
.\.venv\Scripts\python orchestration\run_pipeline.py --full-backfill

# 5. Or run the DAG inside the Airflow container and inspect DAG runs
docker compose exec -T airflow airflow dags test campus_daily_transform
docker compose exec -T airflow airflow dags list-runs -d campus_daily_transform

# 6. Inspect the Gold Star Schema tables in Postgres
docker compose exec -T postgres psql -U campus -d campus -c "
SELECT l.location_name, f.date_key, f.hour, f.total_in, f.total_out, f.net_flow
  FROM marts.fact_footfall_hourly f
  JOIN marts.dim_location l USING (location_id)
 ORDER BY f.date_key DESC, f.hour DESC, l.location_name
 LIMIT 10;"
```

**Airflow Web UI:** http://localhost:8081 (login: `admin` / `admin`)
