# MISSION BRIEF: UNIFIED CAMPUS INTELLIGENCE DASHBOARD

You are taking over the end-to-end development of the **Unified Campus Intelligence Dashboard** project.
The user is a final-year undergraduate student at **IIT Roorkee** preparing for upcoming on-campus placements (in ~3–4 weeks).
They are targeting **Software Development Engineer (SDE)**, **Data Engineering (DE)**, and **AI Engineering** roles.

## 1. USER PROFILE & CONSTRAINTS (CRITICAL)

1. **User Background**: Strong in Python and Data Structures & Algorithms, but a **complete beginner** to data engineering, streaming architectures (Kafka/Redpanda), orchestration (Airflow), data modeling (star schemas), and system design trade-offs.
2. **Interview / Resume Goal**:
   - This is their flagship resume project to fill a critical data engineering gap (previously lacked streaming, ETL, orchestration, and measured performance numbers).
   - **The resume project title is LOCKED by campus verification**:
     `Unified Campus Intelligence Dashboard | Models and Robotics Section (MaRS) | June 2026`
   - Everything built must strictly fit this title and placement context.
   - The user must be able to confidently explain **every single line of code**, architectural decision, design trade-off ("Why X and not Y"), failure mode, and benchmark in a high-stakes technical interview.
3. **Hardware & Environment**:
   - OS: Windows 11 (PowerShell terminal).
   - CPU: AMD Ryzen 5 5600H (6 cores / 12 threads), 16 GB RAM.
   - Docker Desktop 29.7.2, Docker Compose v5.5.0, Python 3.13.1.
4. **Honesty & Integrity Rule**:
   - **All data is SIMULATED.** Every Kafka message carries a `simulated: true` header. Place names (e.g., Central Library, Govind Bhawan, MaRS Workshop) are real IIT Roorkee locations to make the demo realistic, but all sensor counts, ratings, and student hashes are random.
   - **Never invent or estimate numbers.** All benchmarks must be derived from actual executions on the user's machine.

---

## 2. STRICT OPERATIONAL RULES FOR YOU (THE NEW LLM)

1. **Review Existing Files First**:
   - Read `docs/campus_dashboard_handoff.md`, `README.md`, and all files under `docs/` (`00_project_overview.md`, `01_audit.md`, `02_ingestion.md`).
   - Inspect the codebase structure (`ingestion/`, `sql/init/`, `orchestration/`, `benchmarks/`).
2. **Phase-by-Phase Execution**:
   - **Do NOT jump ahead** or build mock solutions.
   - Complete each phase sequentially as outlined in the roadmap below. Test and verify each step using actual terminal commands.
3. **Mandatory Educational Documentation for EVERY Phase**:
   - After completing each phase/week, you MUST create a comprehensive, dedicated markdown document in `docs/` (e.g., `docs/03_batch_modeling.md`, `docs/04_serving_and_benchmarks.md`, `docs/05_interview_playbook.md`).
   - Every doc must follow this exact educational structure:
     * **1. Plain English Explanation**: What this step does, how data flows through it, and Mermaid sequence/flowchart diagrams.
     * **2. Deep Architectural Rationale ("Why X and not Y")**: A side-by-side comparison matrix of alternatives considered vs. chosen (e.g., Redpanda vs. Kafka, JSONB in raw vs. typed raw, Airflow vs. Prefect/Cron, Truncate+Insert vs. Incremental Fact updates, Star schema vs. One Big Table).
     * **3. Simulated vs. Real**: Explicit breakdown of what is simulated vs. what was actually built, tested, and measured.
     * **4. Complete Important Code Explanation**: Explain **only the working of all important code lines** and files created in this phase. Purpose of code lines and logic should be explained **as brief and clear as possible** as the user wants to be thorough with his project understanding to answer confidently in the interview. You can also update current explanation files **(00_project_overview.md, 01_audit.md, 02_ingestion.md)** if needed to make them more detailed. The user wants to be confident in explaining the working of everything. He wants you to explain in a way that he can simply memorise and repeat it in an interview confidently. You can also compare with other similar concepts to make it more understandable.
     * **5. Comprehensive Interview Q&A (Beginner → Deep System Design Follow-ups)**: Anticipate tough interviewer questions with model answers (delivery guarantees, idempotency proofs, backpressure, partition skew, consumer lag, watermarks, schema evolution, query optimization, failure recovery).
     * **6. Verification Guide**: Exact PowerShell / Docker commands so the user can run, inspect, and verify the step themselves.
4. **Resume Bullets Requirement**:
   - At the completion of the project, draft resume bullet points strictly matching the user's placement format:
     * Line length: **110–115 characters per line**.
     * 1-line bullet: < 115 characters.
     * 2-line bullet: 200–230 characters total (so the second line is balanced, not sparse).
     * Maximum 5 lines total for the project section.

---

## 3. ARCHITECTURE OVERVIEW

```mermaid
flowchart LR
    subgraph Producers ["1. Streaming Producer"]
        SIM["simulator.py\n(seeded, 50 msg/s or burst)\n3% dupes, 2% malformed, 2% late"]
    end

    subgraph Broker ["2. Redpanda (Kafka API)"]
        TOPIC["campus.events\n(6 partitions, key=entity)"]
        DLQ["campus.events.dlq\n(1 partition, with error headers)"]
    end

    subgraph ConsumerLayer ["3. Ingestion Consumer"]
        C["consumer.py\nBatch 500 | Pydantic validation\nManual offset commits"]
    end

    subgraph Storage ["4. PostgreSQL Medallion Warehouse"]
        RAW[("raw.events\nPK = event_id (dedup)\nJSONB payload")]
        STG[("staging.*\ntyped tables (footfall, mess, events)\nwatermark-based incremental load")]
        MARTS[("marts.*\nStar schema: dim_date, dim_location...\nfact_footfall_hourly, fact_mess_daily")]
    end

    subgraph Orchestration ["5. Orchestration (Airflow)"]
        AF["campus_daily_transform DAG\nFreshness check → Incremental staging →\nDim refresh → Fact rebuild → Quality checks"]
    end

    subgraph Serving ["6. Serving & Visualization (Upcoming)"]
        API["FastAPI\n(cached analytical endpoints)"]
        DASH["Streamlit\n(campus intelligence dashboard)"]
    end

    SIM -->|"Key = location/hostel/event_id"| TOPIC
    TOPIC --> C
    C -->|"valid (idempotent ON CONFLICT)"| RAW
    C -->|"invalid + error metadata"| DLQ
    C -.->|"commit offsets only after DB & DLQ persist"| TOPIC
    RAW -->|"SQL stored functions"| STG
    STG -->|"SQL aggregation"| MARTS
    AF -.->|"triggers & monitors daily runs"| STG
    AF -.->|"triggers & monitors daily runs"| MARTS
    MARTS --> API --> DASH
```

---

## 4. WHAT HAS BEEN COMPLETED SO FAR (DETAILED CONTEXT)

### Phase 0: Legacy Audit & Cleanup
- An old 3-month-old LLM-generated TypeScript monorepo ("Nexus") was audited. It was a mock chat UI reading hard-coded static arrays with no streaming, no ETL, and no data engineering depth.
- It was completely removed (backed up safely outside the workspace).
- Documented in `docs/01_audit.md`.

### Phase 1: Week 1 — Streaming Ingestion (COMPLETED & VERIFIED)
- **Simulator (`ingestion/campus_pipeline/simulator.py`)**:
  * Simulates 3 campus streams: library/gate footfall (60%), hostel mess feedback (25%), campus event registrations (15%).
  * Injects 3% duplicate messages (re-sends exact earlier payloads with same `event_id`).
  * Injects 2% malformed messages across 8 realistic failure modes: `not_json`, `truncated_json`, `missing_field`, `wrong_type`, `out_of_range`, `unknown_event_type`, `naive_timestamp`, `future_timestamp`.
  * Injects 2% late events (timestamps minutes to hours in the past).
  * Uses deterministic pseudo-random seeds (`--seed 42` for benchmarking; random seed for daemon mode).
- **Schema Contracts (`ingestion/campus_pipeline/schemas.py`)**:
  * Pydantic v2 discriminated union on `event_type`.
  * Strict typing (`StrictInt` rejects `"4"` string coercion).
  * Timezone-aware timestamp validation (`AwareDatetime`), rejecting timestamps > 5 minutes in the future while accepting late events.
  * Privacy: `student_hash` enforces a 16-hex pseudonymous hash, rejecting real student roll numbers.
  * Extensibility: `extra="ignore"` for forward compatibility.
- **Consumer (`ingestion/campus_pipeline/consumer.py`)**:
  * Micro-batching consumer (default batch 500).
  * Validates each message: invalid messages are immediately produced to `campus.events.dlq` with failure headers (`error`, `source_topic`, `source_partition`, `source_offset`) and flushed.
  * Valid messages are written to Postgres `raw.events` using `psycopg3` in a single transaction via `INSERT ... ON CONFLICT (event_id) DO NOTHING`.
  * Offsets are manually and synchronously committed **only after** both DLQ flush and Postgres transaction succeed (At-Least-Once delivery + Idempotent Storage = **Effectively-Once** semantics).
- **Unit Testing**:
  * 9 unit tests in `ingestion/tests/test_pipeline.py` verifying simulator labels, deduplication, seed reproducibility, schema rejection, and extra field handling.
- **Real Benchmark Measurements (`benchmarks/results.md`)**:
  * **Producer Throughput**: **60,081 msg/s** (LZ4 compression, `linger.ms=10`, `acks=all`, `enable.idempotence=true`).
  * **Consumer Throughput (Batch Sweep)**:
    - Batch 100: **1,068 msg/s** (93.6 s)
    - Batch 500: **3,896 msg/s** (25.7 s) — 3.6× speedup
    - Batch 2000: **6,886 msg/s** (14.5 s) — 6.4× speedup
  * **Validation-only Speed**: **97,771 msg/s** (proves pydantic validation is 25× faster than consumer; the real bottleneck is Postgres transaction `fsync` per batch).
  * **Steady-State Pipeline Latency**:
    - p50: **725 ms**, p95: **1,214 ms**, p99: **1,270 ms**, min: 130 ms, max: 1,420 ms.
  * **Replay / Idempotency Test**:
    - Rewound Kafka consumer group offsets to 0 on 100k messages: exactly **0 new rows inserted**, row count remained strictly at 94,928.
  * **Partition Skew Analysis**:
    - 16 entity keys across 6 partitions produced skew: Partition 1 got 0 messages; Partition 2 got 33.9% of traffic. (A key interview talking point on key hashing vs. round-robin).
- **Documentation**:
  * Detailed write-up completed in `docs/02_ingestion.md` and `benchmarks/results.md`.

---

### Phase 2: Week 2 — Batch Transforms & Modeling (IN PROGRESS)

#### What was created just before handoff:
1. **Database Schema (`sql/init/002_staging_marts.sql`)**:
   - `staging.footfall`, `staging.mess_feedback`, `staging.event_registration`: typed tables extracted from `raw.events` JSONB.
   - `marts.dim_location`, `marts.dim_hostel`, `marts.dim_campus_event`, `marts.dim_date`: star-schema dimensions.
   - `marts.fact_footfall_hourly`, `marts.fact_mess_daily`, `marts.fact_event_registrations`: pre-aggregated fact tables with composite primary keys.
   - `staging.watermarks`: watermark tracking table (`table_name`, `last_watermark`) to enable deterministic incremental ETL loads.
2. **PL/pgSQL Transform Functions (`sql/init/003_transform_functions.sql`)**:
   - Staging loaders: `staging.load_footfall()`, `staging.load_mess_feedback()`, `staging.load_event_registration()`. Each reads new rows between `wm_old` and `max(ingested_at)`, performs idempotent upsert (`ON CONFLICT (event_id) DO NOTHING`), advances the watermark, and returns row count.
   - Dimension refreshers: `marts.refresh_dim_date()`, `marts.refresh_dim_location()`, `marts.refresh_dim_hostel()`, `marts.refresh_dim_campus_event()`.
   - Fact builders: `marts.rebuild_fact_footfall_hourly()`, `marts.rebuild_fact_mess_daily()`, `marts.rebuild_fact_event_registrations()` (Truncate + Insert / Upsert, idempotent full rebuilds).
   - Manually tested in Postgres: 7,908 raw rows transformed into 4,764 footfall + 1,941 mess + 1,203 event registration staging rows, correctly populating fact tables. Tested re-running: produced 0 new rows (idempotency confirmed).
3. **Airflow Infrastructure Setup (`docker-compose.yml` & `sql/init/000_create_airflow_db.sql`)**:
   - Added `airflow-init` (one-shot database migration & admin user creation) and `airflow` standalone service (webserver + scheduler + triggerer in a single lightweight container, saving RAM on 16GB laptop).
   - Added `psycopg[binary]>=3.2` via `_PIP_ADDITIONAL_REQUIREMENTS`.
   - Web UI mapped to host port `8081` (leaving `8080` for Redpanda Console).
4. **Airflow DAG (`orchestration/dags/campus_daily_transform.py`)**:
   - `campus_daily_transform`: DAG scheduled daily with `catchup=False` and `max_active_runs=1`.
   - Tasks:
     1. Quality Checks on Raw: `check_raw_freshness` (fails if no data in last 120 mins), `check_raw_row_count` (fails if raw < 100 rows).
     2. Parallel Staging Load: `load_staging_footfall`, `load_staging_mess_feedback`, `load_staging_event_registration`.
     3. Quality Check on Staging: `check_staging_completeness` (verifies sum of staging rows == count of raw rows).
     4. Dimension Refreshes: `refresh_dimensions`.
     5. Mart Fact Rebuilds: `rebuild_fact_footfall`, `rebuild_fact_mess`, `rebuild_fact_registrations`.
     6. Final Quality Gate: `check_marts_not_empty` (verifies every mart fact table has > 0 rows).

#### What YOU must do immediately to finish Week 2:
1. **Verify Airflow Execution**:
   - Check if containers are running: `docker compose ps`
   - Run `docker compose up -d postgres airflow-init airflow`
   - Trigger the DAG via Airflow CLI inside the container or Python script:
     `docker compose exec airflow airflow dags trigger campus_daily_transform`
   - Monitor the run until success:
     `docker compose exec airflow airflow dags list-runs -d campus_daily_transform`
   - If the Airflow container is too heavy or slow on the user's laptop, provide a rock-solid standalone python runner (`orchestration/run_pipeline.py`) that executes the DAG tasks in order while keeping the Airflow DAG intact for resume inspection.
2. **Backfill & Idempotency Proof**:
   - Run the transform a second time or test a historical backfill slice.
   - Query Postgres to confirm zero duplicate rows and identical aggregate values.
3. **Write `docs/03_batch_modeling.md`**:
   - Follow the educational structure:
     * Architecture of the Medallion warehouse (Raw -> Staging -> Marts).
     * Why PL/pgSQL functions inside Postgres instead of Spark / Pandas (data fits in Postgres, zero network serialization, leverages database query planner).
     * Why Star Schema over One Big Table (OBT) or 3NF for campus analytics.
     * Watermarking mechanism and how it guarantees idempotent incremental loads.
     * Quality checks (freshness, volume, completeness) as pipeline circuit breakers.
     * Interview Q&As (SCD types, backfilling historical partitions, handling late-arriving dimensions, push-down vs. pull-up ETL).
     * Verification commands for the user.

---

## 5. REMAINING PHASES TO BE COMPLETED

### Phase 3: Week 3 — Serving Layer & Analytical Benchmarks

1. **Analytical Serving API (`serving/api/`)**:
   - Build a high-performance **FastAPI** service:
     * `GET /health`
     * `GET /api/v1/footfall/hourly?location=...&date=...`
     * `GET /api/v1/mess/ratings?hostel=...&meal=...`
     * `GET /api/v1/events/registrations?event_id=...`
     * In-memory TTL caching (or lightweight cache) to demonstrate production API design.
2. **Interactive Streamlit Dashboard (`serving/dashboard/`)**:
   - Beautiful, clean, responsive UI with dark mode / IIT Roorkee branding.
   - Visualizations:
     * Real-time / Daily Library & Academic Footfall heatmap and peak-hour analysis.
     * Hostel Mess Quality Leaderboard (ratings by hostel and meal, trend over time).
     * Campus Event Registration & Cancellation funnel.
     * Pipeline Health panel (Kafka lag, raw event count, DLQ dead-letter count, latest watermark).
3. **Query Performance Benchmarks (THE INTERVIEW HERO METRIC)**:
   - Create a benchmark script (`benchmarks/query_performance.py` or `.ps1`):
     * Query 1: Calculate hourly footfall directly from raw unindexed JSONB (`raw.events`) using `jsonb_extract_path_text` and grouping.
     * Query 2: Query the same metric from pre-aggregated star schema (`marts.fact_footfall_hourly`).
     * Measure cold cache and warm cache response times across 100k–500k rows.
     * Record actual latency reduction (e.g., 250 ms raw scan vs. 1.8 ms mart index scan = >100× speedup).
     * Add results to `benchmarks/results.md`.
4. **CI/CD Pipeline**:
   - Add GitHub Actions workflow (`.github/workflows/ci.yml`) testing schema validation, simulator contracts, and linting.
5. **Documentation**:
   - Write `docs/04_serving_and_benchmarks.md` with full interview prep and architectural defense.

---

### Phase 4: Week 4 — ML Module, Interview Playbook & Final Polish

1. **Lightweight ML Module (`ml/anomaly_detection.py`)**:
   - Unsupervised anomaly detection using `scikit-learn` (IsolationForest or rolling Z-Score) on hourly footfall facts.
   - Detects abnormal crowd spikes (e.g., exams week library rush, gate sensor failures).
   - Serves anomalies in the FastAPI endpoint and visualizes flagged hours on Streamlit.
2. **Comprehensive Interview Playbook (`docs/05_interview_playbook.md`)**:
   - 30-second elevator pitch.
   - 2-minute architectural walkthrough.
   - 5-minute deep-dive defense:
     * "Why did you build this instead of using managed services?"
     * "How do you handle a broker outage or poisoned messages?"
     * "Why did your partition distribution have skew and how would you fix it in production?"
     * "Walk me through how effectively-once delivery is achieved without 2PC."
     * "Why Postgres for raw events instead of S3/Data Lake or ClickHouse?"
3. **Resume Bullets Formulation**:
   - Draft exactly 4–5 resume bullets adhering strictly to:
     * 110–115 characters per line (no dangling 15-character second lines).
     * Action verb + Technical implementation + Measured impact.
     * Example:
       ```
       Architected streaming ETL pipeline ingesting 60k simulated events/sec via Redpanda, pydantic, and PostgreSQL.
       Built idempotent consumer with DLQ and batched upserts, reaching 6.9k msg/s and 0 duplicate rows on replay.
       Designed star-schema data warehouse in PostgreSQL with Airflow DAGs, reducing analytics query latency by 98%.
       ```
4. **Final README Update**:
   - Update `README.md` to showcase the complete project, measured numbers, architecture diagram, quickstart commands, and links to all docs.

---

## 6. INSTRUCTIONS TO PROCEED RIGHT NOW

Start by saying:
1. "I have thoroughly reviewed the project context, existing code, and handoff plan."
2. Give a concise summary of the current state of the workspace.
3. Immediately resume at **Phase 2 (Week 2)**: verify the Airflow transforms/DAG, test backfill idempotency, and write `docs/03_batch_modeling.md`. Then prompt the user before moving to Phase 3.
