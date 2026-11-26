# Handoff: Unified Campus Intelligence Dashboard

Paste everything below the line into a new chat, opened with `D:\unified_campus_intelligence_dashboard` as the workspace.

---

## Who I am / why this project
- Final-year student at IIT Roorkee, sitting for on-campus placements in about 3–4 weeks. Exams are going on now, so I have roughly 8–10 hours a week for this.
- Targets: mainly **SDE**, also **Data Engineering** and **AI Engineering** roles.
- No real internship. I'm leaning towards an empty internship section and an honest explanation: intern openings have dropped and I refused to fake a certificate or take an unpaid role. The resume entry for my father's company's website is still being decided.
- My resume project **titles are locked** by placement verification. Descriptions can change. This title is locked: **"Unified Campus Intelligence Dashboard | Models and Robotics Section (MaRS) | June 2026"**. The work must fit that name.

## Gaps this project must fill
Current projects: real-time collaborative whiteboard (React, Socket.IO, Mongo, CI/CD, K8s), FlashForge (Fastify, Postgres, Redis, RabbitMQ, high-concurrency orders), OCR+LLM quality control, LSTM stock forecaster, TreeGAN point clouds, Chat&Pay.
Gaps: **data engineering is almost absent** (no streaming, ETL, orchestration, data modeling), there are **no measured numbers**, and distributed-systems depth is thin. This project fills the DE gap and produces real benchmarks.

## Environment
- Windows, PowerShell, 16 GB RAM, no cloud credits (run everything locally, ₹0).
- Docker 29.7.2, Docker Compose v5.5.0, Python 3.13.1.
- Strong Python (DSA in Python), knows pandas, numpy, scikit-learn, basic ML/DL.

## Stack (decided)
| Layer | Choice | Why |
|---|---|---|
| Streaming | Redpanda (Kafka API) | Lighter than Kafka plus Zookeeper; same concepts and clients |
| Orchestration | Airflow (16 GB RAM is enough) | The name recruiters search for |
| Storage | Postgres with `raw`, `staging`, `marts` schemas | Layered (medallion-style) modeling |
| Transform | SQL, optionally dbt-core | Cut first if short on time |
| Serving | FastAPI + Streamlit | Python only, no frontend time sink |
| Infra | Docker Compose, GitHub Actions | One-command `docker compose up` |
Deliberately dropped: ClickHouse and a Next.js frontend (low value for the time).

## Plan
**Week 1, ingestion:** event simulator (mess feedback, event registrations, hostel/library footfall) that deliberately injects duplicates and malformed records. Optionally one real scraped source. A consumer that validates schemas (pydantic), deduplicates (event_id primary key with `ON CONFLICT DO NOTHING`, idempotent writes), and routes bad records to a dead-letter queue. Data lands in `raw`. Measure throughput.
**Week 2, batch and modeling:** Airflow DAG with idempotent daily loads, backfills, retries, and data-quality checks (nulls, freshness, row counts). Star schema in `marts` with incremental aggregates. Verify that a backfill reproduces the same results.
**Week 3, serving and metrics:** FastAPI with caching, Streamlit dashboard. Benchmarks: events/sec, end-to-end latency, query time before and after pre-aggregation. README with architecture diagram, GitHub Actions CI.
**Week 4, buffer:** optional scikit-learn anomaly detection on footfall or ratings. Interview practice.
If behind: cut dbt and ML first, **never the benchmarks**.

## Rules for the agent
1. **Audit the existing files first.** The folder has LLM-generated code from about 3 months ago. Keep what's sound, delete the rest, and report what was removed and why. Keep only code I can explain line by line.
2. **Honesty:** simulated data must be labeled as simulated. Never invent metrics; benchmarks come from real runs.
3. **Teach me.** After every completed step, write `docs/NN_<step>.md` explaining:
   - what was built and how it works (with diagrams)
   - why X and not Y for every design choice
   - what is simulated versus real, and what I did versus what I didn't do
   - likely interview questions with model answers (beginner to deep follow-ups: delivery semantics, idempotency, partitioning, consumer lag, backpressure, DLQ, backfills, schema evolution, scaling)
   - commands to run and verify it myself
   Also keep `docs/00_project_overview.md` with a 30-second pitch, a 2-minute walkthrough, and the architecture.
4. At the end, write resume bullets in my format: each line is about 110–115 chars. One-line bullets under 115 chars; two-line bullets about 200–230 chars, so the second line isn't sparse. 5 lines max in total.
5. Keep responses concise.

## First task
Audit `D:\unified_campus_intelligence_dashboard`, then start Week 1.
