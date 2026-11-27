# Unified Campus Intelligence Dashboard

**Models and Robotics Section (MaRS) | IIT Roorkee | June 2026**

An end-to-end streaming and batch data engineering platform that ingests simulated campus telemetry through **Redpanda (Kafka API)**, validates schemas with **Pydantic v2**, routes malformed payloads to a **Dead-Letter Queue (DLQ)**, transforms data incrementally into a **PostgreSQL Kimball Star Schema** orchestrated by **Apache Airflow**, detects crowd surges and sensor faults with **scikit-learn (`IsolationForest` on seasonal robust-Z features)**, and serves analytics via **FastAPI** (with bounded LRU+TTL caching) and a 4-tab **Streamlit** dashboard.

> **All data is simulated (`simulated: true`).** Place names represent IIT Roorkee campus locations for realistic demonstration; all sensor readings, mess ratings, and student hashes are synthetically generated. Every benchmark number below is measured from real executions on this machine.

---

## Architecture

```mermaid
flowchart LR
    subgraph Producers ["1. Streaming Producer"]
        SIM["simulator.py\n(60,081 msg/s burst)\n3% dupes | 2% malformed | 2% late"]
    end

    subgraph Broker ["2. Redpanda (Kafka API)"]
        TOPIC["campus.events\n(6 partitions)"]
        DLQ["campus.events.dlq\n(1 partition + error headers)"]
    end

    subgraph ConsumerLayer ["3. Ingestion Consumer"]
        C["consumer.py\nPydantic v2 (97.8k msg/s)\nManual offset commit"]
    end

    subgraph Warehouse ["4. PostgreSQL 16 Medallion Warehouse (IST)"]
        RAW[("raw.events (Bronze)\nPK = event_id (dedup)\nJSONB payload")]
        STG[("staging.* (Silver)\nTyped tables + watermarks\non ingested_at")]
        MARTS[("marts.* (Gold Star Schema)\n4 dim_* + 3 fact_* +\nfact_footfall_anomalies")]
    end

    subgraph Orchestration ["5. Orchestration & ML"]
        AF["Airflow DAG\ncampus_daily_transform\n+ run_pipeline.py"]
        ML["ml/anomaly_detection.py\nSeasonal Robust-Z +\nIsolationForest"]
    end

    subgraph Serving ["6. Serving & Visualization"]
        API["FastAPI (port 8000)\nO(1) OrderedDict TTLCache"]
        DASH["Streamlit (port 8501)\n4-Tab Campus Dashboard"]
    end

    SIM -->|"key = entity"| TOPIC --> C
    C -->|"valid (ON CONFLICT DO NOTHING)"| RAW
    C -->|"invalid + error metadata"| DLQ
    C -.->|"commit offsets after DB & DLQ"| TOPIC
    RAW -->|"PL/pgSQL incremental ELT"| STG -->|"Star schema build"| MARTS
    AF -.->|"quality gates & triggers"| STG & MARTS
    MARTS <-->|"score & persist"| ML
    MARTS --> API --> DASH
```

---

## Measured Performance (Verified on Ryzen 5 5600H, 16 GB RAM)

| Layer / Metric | Measured Value | Details |
|---|---|---|
| **Producer Throughput** | **60,081 msg/s** | 100k messages in `1.66 s` (`acks=all`, `enable.idempotence=true`, `lz4`, `linger.ms=10`) |
| **Schema Validation Speed** | **97,771 msg/s** | Standalone Pydantic v2 discriminated union (`TypeAdapter`), 25× faster than DB sink |
| **Consumer Throughput** | **1,068 → 3,896 → 6,886 msg/s** | Batch-100 (`93.6 s`) → Batch-500 (`25.7 s`) → Batch-2000 (`14.5 s`, **6.4× speedup**) |
| **Steady-State Latency** | **p50: 725 ms \| p95: 1,214 ms** | Measured at 200 msg/s via `ingested_at - kafka_ts` |
| **Idempotency Replay Proof** | **0 duplicate rows** | Rewound consumer offsets to `0` across 100k messages (`94,928` rows unchanged) |
| **Batch ELT Throughput** | **114,063 rows in 5.57 s** | Full 14-day warehouse build (`raw` → `staging` → `marts`); no-op incremental run in **0.34 s** |
| **Star Schema Query Speedup (Footfall)** | **160.0× faster (99.38% reduction)** | `30.41 ms` (`raw.events` JSONB, `3,225` pages) → `0.190 ms` (`marts.fact_footfall_hourly`, `8` pages, 224 buckets) |
| **Star Schema Query Speedup (Mess)** | **128.3× faster (99.22% reduction)** | `14.76 ms` (`raw.events` JSONB, `3,227` pages) → `0.115 ms` (`marts.fact_mess_daily`, `7` pages, 56 buckets) |
| **Client Wall-Clock Query Speedup** | **21.3×–29.1× faster (Warm p50)** | `24.76 ms → 0.85 ms` (footfall) and `16.01 ms → 0.75 ms` (mess) over Docker TCP |
| **FastAPI `TTLCache` Latency** | **1.59–1.94 ms HTTP p50 (8.7×–9.7×)** | vs. `15.5–16.9 ms` HTTP miss (`< 0.01 ms` / ~5 µs in-process `OrderedDict` lookup) |
| **ML Anomaly Detection Quality** | **0.961 PR-AUC \| 12/12 Recall** | Seasonal robust-Z `IsolationForest` across 1,050 hours in `509 ms` (vs. `0.729` AP naive baseline) |

Full benchmark report: **[benchmarks/results.md](benchmarks/results.md)**

---

## Quick Start

```powershell
# 1. Start full stack (Redpanda, Console, Postgres 16, Airflow, FastAPI, Streamlit)
docker compose up -d --build redpanda topics console postgres airflow-init airflow api dashboard

# 2. Set up Python virtual environment & install dependencies
python -m venv .venv
.\.venv\Scripts\pip install -r ingestion\requirements.txt -r serving\requirements.txt

# 3. Produce 120k simulated events across 14 days (with 12 planted anomalies) & consume into Postgres
Push-Location ingestion
..\.venv\Scripts\python -m campus_pipeline.simulator --count 120000 --rate 0 --seed 42 --backfill-days 14 --anomalies 12 --truth-file ..\ml\ground_truth.json
..\.venv\Scripts\python -m campus_pipeline.consumer --batch-size 2000 --exit-when-idle 5
Pop-Location

# 4. Run incremental Medallion ELT pipeline (or via Airflow: docker compose exec -T airflow airflow dags test campus_daily_transform 2026-10-21)
.\.venv\Scripts\python orchestration\run_pipeline.py

# 5. Run ML anomaly detection & score against planted ground truth
.\.venv\Scripts\python -m ml.anomaly_detection
.\.venv\Scripts\python -m ml.evaluate --truth-file ml\ground_truth.json

# 6. Run Raw JSONB vs. Star Schema & HTTP API latency benchmarks
.\.venv\Scripts\python benchmarks\query_performance.py
.\.venv\Scripts\python benchmarks\api_latency.py --base-url http://localhost:8000

# 7. Run all 19 automated unit & integration tests
Push-Location ingestion
..\.venv\Scripts\python -m pytest -v
Pop-Location
```

---

## Project Structure

```
unified_campus_intelligence_dashboard/
├── .github/workflows/ci.yml              # GitHub Actions CI (Postgres 16 service, ruff, 19 pytest tests)
├── docker-compose.yml                    # Full stack: Redpanda, Console, Postgres, Airflow, API, UI
├── sql/init/
│   ├── 000_create_airflow_db.sql         # Conditional \gexec creation of Airflow metadata DB
│   ├── 001_raw.sql                       # IST timezone + Medallion schemas + raw.events (JSONB + lineage)
│   ├── 002_staging_marts.sql             # Typed staging tables, watermarks, Kimball Star Schema
│   ├── 003_transform_functions.sql       # Safe watermark ceiling + 10 idempotent PL/pgSQL functions
│   └── 004_ml.sql                        # Gold ML table: marts.fact_footfall_anomalies
├── ingestion/
│   ├── campus_pipeline/
│   │   ├── config.py                     # Environment-driven configuration
│   │   ├── schemas.py                    # Pydantic v2 discriminated union contracts
│   │   ├── simulator.py                  # Seeded live & 14-day backfill event generator + chaos injection
│   │   └── consumer.py                   # Micro-batch consumer with DLQ & manual offset commits
│   └── tests/
│       ├── conftest.py                   # Auto-seeds empty warehouse for CI integration tests
│       ├── test_pipeline.py              # Week 1 schema, dedup & reproducibility tests (9 tests)
│       ├── test_batch_modeling.py        # Week 2 warehouse invariants & DAG AST tests (5 tests)
│       └── test_serving_and_benchmarks.py # Week 3 & 4 API, TTLCache & seasonal ML tests (5 tests)
├── orchestration/
│   ├── dags/campus_daily_transform.py    # 11-task Apache Airflow DAG with quality circuit breakers
│   └── run_pipeline.py                   # Fast standalone CLI runner (--reset-watermarks / --full-backfill)
├── serving/
│   ├── api/main.py                       # FastAPI analytical service + O(1) OrderedDict TTLCache
│   └── dashboard/app.py                  # 4-tab Streamlit campus intelligence dashboard
├── ml/
│   ├── anomaly_detection.py              # Seasonal robust-Z + sample-size-aware dir_z IsolationForest
│   └── evaluate.py                       # Ground-truth PR-AUC & recall evaluator (seasonal vs. naive)
├── benchmarks/
│   ├── results.md                        # Complete measured benchmark report
│   ├── batch_sweep.ps1                   # Consumer batch size sweep (100 / 500 / 2000)
│   ├── validate_only.py                  # Standalone Pydantic validation speed test
│   ├── steady_state_latency.ps1          # Steady-state p50/p95/p99 latency test
│   ├── query_performance.py              # Raw JSONB vs. Star Schema EXPLAIN ANALYZE benchmark
│   └── api_latency.py                    # End-to-end FastAPI HTTP cache miss vs. hit benchmark
└── docs/
    ├── 00_project_overview.md            # Executive summary, pitch & documentation index
    ├── 01_audit.md                       # Legacy codebase audit & removal rationale
    ├── 02_ingestion.md                   # Week 1 deep dive: streaming, DLQ, idempotency, Q&A
    ├── 03_batch_modeling.md              # Week 2 deep dive: Medallion, Star Schema, Airflow, Q&A
    ├── 04_serving_and_benchmarks.md      # Week 3 deep dive: FastAPI, TTLCache, 160x speedup, Q&A
    └── 05_interview_playbook.md          # Week 4 deep dive: seasonal ML, pitches & resume bullets
```

---

## Service Ports

| Service | Host URL | Credentials / Notes |
|---|---|---|
| **Redpanda Kafka API** | `localhost:19092` | External Kafka bootstrap server |
| **Redpanda Console UI** | `http://localhost:8080` | Inspect topics, partitions, DLQ headers, consumer lag |
| **PostgreSQL 16 Warehouse** | `localhost:5433` | `user=campus`, `password=campus`, `db=campus` (`Asia/Kolkata`) |
| **Apache Airflow Web UI** | `http://localhost:8081` | `admin` / `admin` (`campus_daily_transform` DAG) |
| **FastAPI Swagger Docs** | `http://localhost:8000/docs` | Analytical REST endpoints + `/health` |
| **Streamlit Dashboard** | `http://localhost:8501` | 4-tab interactive visual analytics |

---

## Educational & Interview Documentation

- **[docs/00_project_overview.md](docs/00_project_overview.md)** — 30-second pitch, 2-minute walkthrough, and architecture overview
- **[docs/01_audit.md](docs/01_audit.md)** — Why the legacy prototype was scrapped and rebuilt from first principles
- **[docs/02_ingestion.md](docs/02_ingestion.md)** — Week 1: Redpanda, Pydantic v2 contracts, DLQ, effectively-once proofs, code guide & Q&A
- **[docs/03_batch_modeling.md](docs/03_batch_modeling.md)** — Week 2: Medallion warehouse, Kimball Star Schema, PL/pgSQL watermarks, Airflow DAG & Q&A
- **[docs/04_serving_and_benchmarks.md](docs/04_serving_and_benchmarks.md)** — Week 3: FastAPI `TTLCache`, Streamlit, `EXPLAIN ANALYZE` 160× speedup proof & Q&A
- **[docs/05_interview_playbook.md](docs/05_interview_playbook.md)** — Week 4: Seasonal `IsolationForest` + evaluation, master interview scripts, cheat sheet & 110–115 char resume bullets
