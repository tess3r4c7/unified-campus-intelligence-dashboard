# Unified Campus Intelligence Dashboard

**Models and Robotics Section (MaRS) | IIT Roorkee | June 2026**

An end-to-end streaming and batch data engineering platform that ingests simulated campus telemetry through **Redpanda (Kafka API)**, validates schemas with **Pydantic v2**, routes malformed payloads to a **Dead-Letter Queue (DLQ)**, transforms data incrementally into a **PostgreSQL Kimball Star Schema** orchestrated by **Apache Airflow**, detects crowd anomalies with **scikit-learn (`IsolationForest`)**, and serves analytics via **FastAPI** (with bounded LRU+TTL caching) and a 4-tab **Streamlit** dashboard.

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

    subgraph Warehouse ["4. PostgreSQL 16 Medallion Warehouse"]
        RAW[("raw.events (Bronze)\nPK = event_id (dedup)\nJSONB payload")]
        STG[("staging.* (Silver)\nTyped tables + watermarks\non ingested_at")]
        MARTS[("marts.* (Gold Star Schema)\n4 dim_* + 3 fact_* +\nfact_footfall_anomalies")]
    end

    subgraph Orchestration ["5. Orchestration & ML"]
        AF["Airflow DAG\ncampus_daily_transform\n+ run_pipeline.py"]
        ML["ml/anomaly_detection.py\nIsolationForest + Z-Score"]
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
| **Batch ELT Throughput** | **95,048 rows in 5.54 s** | Incremental watermark load (`raw` → `staging` → `marts`, 114,641 total rows) |
| **Star Schema Query Speedup (Footfall)** | **187.6× faster (99.47% reduction)** | `25.883 ms` (`raw.events` JSONB, `3,220` pages) → `0.138 ms` (`marts.fact_footfall_hourly`, `6` pages) |
| **Star Schema Query Speedup (Mess)** | **201.5× faster (99.50% reduction)** | `14.310 ms` (`raw.events` JSONB, `3,222` pages) → `0.071 ms` (`marts.fact_mess_daily`, `4` pages) |
| **Client Wall-Clock Query Speedup** | **27.0×–29.2× faster (Warm p50)** | `23.74 ms → 0.88 ms` (footfall) and `16.91 ms → 0.58 ms` (mess) over Docker TCP |
| **FastAPI `TTLCache` Hit Latency** | **0.005 ms (5 µs)** | Bounded `OrderedDict` LRU+TTL cache (`max_size=256`, `TTL=30s`) |
| **ML Anomaly Detection** | **403 loc-hours in 856 ms** | Per-location `IsolationForest(n_estimators=100)` + inflow `Z-Score` |

Full benchmark report: **[benchmarks/results.md](benchmarks/results.md)**

---

## Quick Start

```powershell
# 1. Start core infrastructure (Redpanda, Console, Postgres 16, Airflow)
docker compose up -d redpanda topics console postgres airflow-init airflow

# 2. Set up Python virtual environment & install dependencies
python -m venv .venv
.\.venv\Scripts\pip install -r ingestion\requirements.txt -r serving\requirements.txt

# 3. Produce 100k simulated events & consume into Postgres raw.events
Push-Location ingestion
..\.venv\Scripts\python -m campus_pipeline.simulator --count 100000 --rate 0 --seed 42
..\.venv\Scripts\python -m campus_pipeline.consumer --batch-size 2000 --exit-when-idle 5
Pop-Location

# 4. Run incremental Medallion ELT pipeline (raw -> staging -> marts)
.\.venv\Scripts\python orchestration\run_pipeline.py

# 5. Run ML anomaly detection (IsolationForest + Z-Score)
.\.venv\Scripts\python -m ml.anomaly_detection

# 6. Run Raw JSONB vs. Star Schema query performance benchmark
.\.venv\Scripts\python benchmarks\query_performance.py

# 7. Run all 18 automated unit & integration tests
Push-Location ingestion
..\.venv\Scripts\python -m pytest -v
Pop-Location

# 8. Launch FastAPI & Streamlit Dashboard
.\.venv\Scripts\python -m uvicorn serving.api.main:app --port 8000
.\.venv\Scripts\python -m streamlit run serving\dashboard\app.py --server.port 8501
```

---

## Project Structure

```
unified_campus_intelligence_dashboard/
├── .github/workflows/ci.yml              # GitHub Actions CI (compile, ruff lint, pytest)
├── docker-compose.yml                    # Full stack: Redpanda, Console, Postgres, Airflow, API, UI
├── sql/init/
│   ├── 000_create_airflow_db.sql         # Autonomous dblink creation of Airflow metadata DB
│   ├── 001_raw.sql                       # Medallion schemas + raw.events (JSONB + Kafka lineage)
│   ├── 002_staging_marts.sql             # Typed staging tables, watermarks, Kimball Star Schema
│   └── 003_transform_functions.sql       # 10 idempotent PL/pgSQL incremental & rebuild functions
├── ingestion/
│   ├── campus_pipeline/
│   │   ├── config.py                     # Environment-driven configuration
│   │   ├── schemas.py                    # Pydantic v2 discriminated union contracts
│   │   ├── simulator.py                  # Seeded chaos-injecting event generator
│   │   └── consumer.py                   # Micro-batch consumer with DLQ & manual offset commits
│   └── tests/
│       ├── test_pipeline.py              # Week 1 unit tests (9 tests)
│       ├── test_batch_modeling.py        # Week 2 warehouse & DAG tests (5 tests)
│       └── test_serving_and_benchmarks.py # Week 3 & 4 API, TTLCache & ML tests (4 tests)
├── orchestration/
│   ├── dags/campus_daily_transform.py    # 11-task Apache Airflow DAG with quality circuit breakers
│   └── run_pipeline.py                   # Fast standalone CLI runner (--reset-watermarks / --full-backfill)
├── serving/
│   ├── api/main.py                       # FastAPI analytical service + O(1) OrderedDict TTLCache
│   └── dashboard/app.py                  # 4-tab Streamlit campus intelligence dashboard
├── ml/
│   └── anomaly_detection.py              # Unsupervised IsolationForest + Z-Score footfall detector
├── benchmarks/
│   ├── results.md                        # Complete measured benchmark report
│   ├── batch_sweep.ps1                   # Consumer batch size sweep (100 / 500 / 2000)
│   ├── validate_only.py                  # Standalone Pydantic validation speed test
│   ├── steady_state_latency.ps1          # Steady-state p50/p95/p99 latency test
│   └── query_performance.py              # Raw JSONB vs. Star Schema EXPLAIN ANALYZE benchmark
└── docs/
    ├── 00_project_overview.md            # Executive summary, pitch & documentation index
    ├── 01_audit.md                       # Legacy codebase audit & removal rationale
    ├── 02_ingestion.md                   # Week 1 deep dive: streaming, DLQ, idempotency, Q&A
    ├── 03_batch_modeling.md              # Week 2 deep dive: Medallion, Star Schema, Airflow, Q&A
    ├── 04_serving_and_benchmarks.md      # Week 3 deep dive: FastAPI, TTLCache, 188x speedup, Q&A
    └── 05_interview_playbook.md          # Week 4 deep dive: ML module, 30s/2m/5m pitches, resume bullets
```

---

## Service Ports

| Service | Host URL | Credentials / Notes |
|---|---|---|
| **Redpanda Kafka API** | `localhost:19092` | External Kafka bootstrap server |
| **Redpanda Console UI** | `http://localhost:8080` | Inspect topics, partitions, DLQ headers, consumer lag |
| **PostgreSQL 16 Warehouse** | `localhost:5433` | `user=campus`, `password=campus`, `db=campus` |
| **Apache Airflow Web UI** | `http://localhost:8081` | `admin` / `admin` (`campus_daily_transform` DAG) |
| **FastAPI Swagger Docs** | `http://localhost:8000/docs` | Analytical REST endpoints + `/health` |
| **Streamlit Dashboard** | `http://localhost:8501` | 4-tab interactive visual analytics |

---

## Educational & Interview Documentation

- **[docs/00_project_overview.md](docs/00_project_overview.md)** — 30-second pitch, 2-minute walkthrough, and architecture overview
- **[docs/01_audit.md](docs/01_audit.md)** — Why the legacy prototype was scrapped and rebuilt from first principles
- **[docs/02_ingestion.md](docs/02_ingestion.md)** — Week 1: Redpanda, Pydantic v2 contracts, DLQ, effectively-once proofs, code guide & Q&A
- **[docs/03_batch_modeling.md](docs/03_batch_modeling.md)** — Week 2: Medallion warehouse, Kimball Star Schema, PL/pgSQL watermarks, Airflow DAG & Q&A
- **[docs/04_serving_and_benchmarks.md](docs/04_serving_and_benchmarks.md)** — Week 3: FastAPI `TTLCache`, Streamlit, `EXPLAIN ANALYZE` 188× speedup proof & Q&A
- **[docs/05_interview_playbook.md](docs/05_interview_playbook.md)** — Week 4: `IsolationForest` ML detector, master interview defense scripts, cheat sheet & 110–115 char resume bullets
