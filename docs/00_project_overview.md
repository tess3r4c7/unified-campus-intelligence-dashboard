# Unified Campus Intelligence Dashboard

## What is this?

An **end-to-end streaming and batch data engineering platform** that ingests simulated campus telemetry (library gate footfall, hostel mess feedback ratings, MaRS workshop registrations) through **Redpanda (Kafka API)**, validates schemas with **Pydantic v2**, routes bad records to a **Dead-Letter Queue**, incrementally transforms raw JSONB events into a **PostgreSQL Kimball Star Schema** orchestrated by **Apache Airflow**, flags abnormal crowd surges with **scikit-learn (`IsolationForest`)**, and serves analytics via **FastAPI** and **Streamlit** — with measured, reproducible benchmarks on every claim.

Built as a flagship placement project at **IIT Roorkee** for the **Models and Robotics Section (MaRS)**, targeting **SDE / Data Engineering / AI Engineering** roles.

> **All data is simulated.** Place names are real IIT Roorkee locations to make the demo readable; every value is synthetically generated. Each Kafka message carries a `simulated: true` header.

---

## 30-second pitch

> "For the Models and Robotics Section at IIT Roorkee, I architected an end-to-end streaming and batch data engineering platform that processes simulated campus telemetry — library gate footfall, hostel mess ratings, and event registrations. A seeded Python producer streams up to **60,000 events/sec** into **Redpanda**, where a micro-batch consumer validates schemas with **Pydantic v2** at **98k msg/sec**, routes malformed payloads to a **Dead-Letter Queue** with failure headers, and performs idempotent batched upserts into **PostgreSQL** at **6,900 msg/sec** with **zero duplicates on a 100k-message replay**. Downstream, an **Apache Airflow** DAG incrementally transforms raw JSONB data using high-water marks into a **Kimball Star Schema**, which reduced analytical query execution time by **99.5% (188× faster)** and cut buffer page reads by **537×**. Finally, the Gold marts power an **IsolationForest** anomaly detector, a **FastAPI** service with an $O(1)$ LRU+TTL cache, and a 4-tab **Streamlit** dashboard."

---

## Architecture

```mermaid
flowchart LR
    subgraph Producers
        SIM["simulator.py\n(seeded, 60k msg/s)"]
    end

    subgraph "Redpanda (Kafka API)"
        T["campus.events\n6 partitions"]
        DLQ["campus.events.dlq"]
    end

    subgraph Consumer
        C["consumer.py\nbatch validation"]
    end

    subgraph "PostgreSQL Medallion Warehouse"
        RAW["raw.events\nPK = event_id"]
        STG["staging.*\nwatermark ELT"]
        MARTS["marts.*\nStar Schema + ML"]
    end

    subgraph "Orchestration & ML"
        AF["Airflow DAG\n+ run_pipeline.py"]
        ML["IsolationForest\n+ Z-Score"]
    end

    subgraph Serving
        API["FastAPI + TTLCache"]
        DASH["Streamlit UI"]
    end

    SIM -->|"key = entity"| T
    T --> C
    C -->|"valid"| RAW
    C -->|"invalid + error headers"| DLQ
    C -.->|"commit offsets\nonly after DB write"| T
    RAW --> STG --> MARTS
    AF -.-> STG & MARTS
    MARTS <--> ML
    MARTS --> API --> DASH
```

---

## 2-minute walkthrough

### Week 1 — Streaming Ingestion (done ✓)
The **simulator** ([`simulator.py`](../ingestion/campus_pipeline/simulator.py)) generates three event types with deliberate chaos injection (3% duplicates, 2% malformed across 8 failure modes, 2% late events up to 48h old).
The **consumer** ([`consumer.py`](../ingestion/campus_pipeline/consumer.py)) reads micro-batches from Redpanda, validates each with Pydantic v2 ([`schemas.py`](../ingestion/campus_pipeline/schemas.py)), routes invalid records to `campus.events.dlq` with failure headers, and inserts valid records into `raw.events` with `ON CONFLICT (event_id) DO NOTHING`. Offsets are committed synchronously only after both the DLQ flush and DB transaction succeed (**effectively-once** semantics, verified via 100k replay).

### Week 2 — Batch Transforms, Star Schema & Airflow (done ✓)
An **Apache Airflow** DAG ([`campus_daily_transform.py`](../orchestration/dags/campus_daily_transform.py)) and standalone runner ([`run_pipeline.py`](../orchestration/run_pipeline.py)) execute PL/pgSQL functions ([`003_transform_functions.sql`](../sql/init/003_transform_functions.sql)) that incrementally extract new rows using `staging.watermarks` (tracked on `ingested_at` so late-arriving events are never dropped) into typed `staging.*` tables, and build a **Kimball Star Schema** (`dim_date`, `dim_location`, `dim_hostel`, `dim_campus_event` + `fact_footfall_hourly`, `fact_mess_daily`, `fact_event_registrations`). Protected by pre-load and post-load data quality circuit breakers.

### Week 3 — Serving, Caching, CI/CD & Query Benchmarks (done ✓)
A **FastAPI** service ([`serving/api/main.py`](../serving/api/main.py)) serves the Gold Star Schema with a thread-safe `OrderedDict` LRU+TTL cache (`5 µs` hit latency) to a 4-tab **Streamlit** dashboard ([`serving/dashboard/app.py`](../serving/dashboard/app.py)). Benchmarked across **114,641 events** ([`query_performance.py`](../benchmarks/query_performance.py)): the Star Schema reduced PostgreSQL engine execution time by **99.47% (187.6× speedup)** on hourly footfall and **99.50% (201.5× speedup)** on daily mess ratings while cutting 8KB buffer reads from **3,220 pages to 6 pages**.

### Week 4 — Unsupervised ML Anomaly Detection & Interview Playbook (done ✓)
An unsupervised ML module ([`ml/anomaly_detection.py`](../ml/anomaly_detection.py)) fits a per-location `IsolationForest` (`scikit-learn`) and inflow `Z-Score` on hourly footfall facts to flag abnormal crowd surges and sensor imbalances into `marts.fact_footfall_anomalies`. Full interview defense and character-verified resume bullets are compiled in [`docs/05_interview_playbook.md`](05_interview_playbook.md).

---

## Documentation Index

| Document | What it covers |
|---|---|
| [01_audit.md](01_audit.md) | Legacy prototype audit: what was removed and why |
| [02_ingestion.md](02_ingestion.md) | Week 1 deep dive: Redpanda, Pydantic v2, DLQ, effectively-once replay proof, code guide & Q&A |
| [03_batch_modeling.md](03_batch_modeling.md) | Week 2 deep dive: Medallion warehouse, Kimball Star Schema, PL/pgSQL watermarks, Airflow DAG & Q&A |
| [04_serving_and_benchmarks.md](04_serving_and_benchmarks.md) | Week 3 deep dive: FastAPI `TTLCache`, Streamlit dashboard, `EXPLAIN ANALYZE` 188× speedup proof & Q&A |
| [05_interview_playbook.md](05_interview_playbook.md) | Week 4 deep dive: `IsolationForest` ML detector, 30s/2m/5m interview scripts, cheat sheet & resume bullets |
| [benchmarks/results.md](../benchmarks/results.md) | All measured throughput, latency, backfill, and query speedup numbers |
