# Benchmark Results

> **All numbers are from real runs, not estimates.**
> Data is **simulated** — no real campus data.
> Benchmarks were run on the host (not inside Docker) against containerized Redpanda, PostgreSQL 16, Airflow, and FastAPI.

## Environment

| Component | Details |
|---|---|
| CPU | AMD Ryzen 5 5600H, 6 cores / 12 threads |
| RAM | 16 GB |
| OS | Windows 11, Docker Desktop 29.7.2, Compose v5.5.0 |
| Python | 3.13.1 (host), 3.12 (serving & Airflow containers) |
| Redpanda | v24.2.7, dev-container mode, smp=1, 1 GB RAM, single node |
| Postgres | 16-alpine, `TimeZone = Asia/Kolkata`, host port 5433 |
| Key libraries | confluent-kafka 2.16.0, psycopg 3.3.6, pydantic 2.14.1, scikit-learn 1.9.1, fastapi 0.158.1 |

---

## 1. Producer throughput

Burst mode (`--count 100000 --rate 0 --seed 42`), all messages to `campus.events` (6 partitions):

| Metric | Value |
|---|---|
| Messages sent | 100,000 |
| Valid / duplicate / malformed | 94,928 / 2,957 / 2,115 |
| Delivery errors | 0 |
| Elapsed | 1.66 s |
| **Produce rate** | **60,081 msg/s** |

Producer settings: `acks=all`, `enable.idempotence=true`, `linger.ms=10`, `compression.type=lz4`.

---

## 2. Consumer throughput — batch-size sweep

Each run: truncate `raw.events`, reset consumer group to offset 0, re-consume the same 100k messages.

| Batch size | Throughput (msg/s) | Elapsed (s) | Speedup vs batch-100 |
|---:|---:|---:|---:|
| 100 | 1,068 | 93.6 | 1.0× |
| 500 | 3,896 | 25.7 | 3.6× |
| 2,000 | 6,886 | 14.5 | 6.4× |

All three runs produced identical results: 94,928 inserted, 2,957 duplicates, 2,115 dead-lettered.

**Why larger batches are faster:** each batch is one Postgres transaction (one `BEGIN`/`COMMIT`, one `fsync`). Batch-100 does 1,000 transactions; batch-2000 does 50. The `fsync` cost is amortised over more rows.

---

## 3. Validation-only throughput

Isolated decode + pydantic validation (no Kafka, no Postgres), 100k messages:

| Metric | Value |
|---|---|
| Messages | 100,000 |
| OK / rejected | 97,885 / 2,115 |
| Elapsed | 1.02 s |
| **Validation rate** | **97,771 msg/s** |

**Conclusion:** validation is ~25× faster than the consumer at batch-500. The bottleneck is the Postgres insert path, not pydantic.

---

## 4. Steady-state latency

Simulator at 200 msg/s for 30 seconds (6,000 messages), consumer running concurrently with batch-500.
Latency = `ingested_at` (Postgres `clock_timestamp()` at insert) − `kafka_ts` (broker receive time).

| Percentile | Latency |
|---|---|
| min | 130 ms |
| **p50** | **725 ms** |
| p95 | 1,214 ms |
| p99 | 1,270 ms |
| max | 1,420 ms |

This includes: Kafka delivery + consumer `poll()` wait (up to 1 s timeout) + decode + validate + batch accumulation + DB insert + commit.

The p50 of ~725 ms is dominated by the consumer's `consume(timeout=1.0)` call: at 200 msg/s with batch-500, it takes ~2.5 s to fill a batch, so the consumer often fires on the 1 s timeout with a partial batch.

**Note:** the burst-mode latency (p50 ~21 s) measures how long it takes to drain a 100k backlog, not pipeline latency. The steady-state numbers above are the real latency.

---

## 5. Idempotency / replay test

After consuming all 100k messages, offsets were rewound to 0 and the entire topic was re-consumed:

| Metric | First run | Replay |
|---|---|---|
| Consumed | 100,000 | 100,000 |
| Inserted | 94,928 | **0** |
| Duplicates | 2,957 | 97,885 |
| Dead-lettered | 2,115 | 2,115 |
| `raw.events` row count | 94,928 | **94,928** (unchanged) |

**This proves** that at-least-once delivery + idempotent sink = effectively-once results. A crash at any point between the DB commit and the offset commit causes a re-read, but the primary key prevents duplicate rows.

---

## 6. Partition distribution

With 16 distinct keys hashed onto 6 partitions:

| Partition | Messages | Share |
|---:|---:|---:|
| 0 | 22,086 | 22.1% |
| 1 | 0 | 0.0% |
| 2 | 33,878 | 33.9% |
| 3 | 10,034 | 10.0% |
| 4 | 23,995 | 24.0% |
| 5 | 10,007 | 10.0% |

**Skew:** partition 1 is empty, partition 2 has 34% of traffic. A 6-consumer group would have one idle consumer. Fix: higher-cardinality keys (e.g. `location+sensor_id`), or a null key for order-insensitive data like footfall counts.

---

## 7. Where the bottleneck is

```
Producer (60k msg/s) → Redpanda → Consumer
                                    ├── validate (98k msg/s)  ← not the bottleneck
                                    ├── DLQ produce + flush   ← small (<3% of messages)
                                    └── Postgres INSERT       ← THE BOTTLENECK
                                         batch-100:  1.1k msg/s
                                         batch-500:  3.9k msg/s
                                         batch-2000: 6.9k msg/s
```

To go faster: `COPY` into a temp table + `INSERT ... ON CONFLICT` from temp, or batch with `unnest()`. Or: multiple consumer instances (up to 6, the partition count).

---

## 8. Batch Transform & Backfill Performance (Week 2)

Measured on the 14-day campus dataset (`--count 120000 --seed 42 --backfill-days 14 --anomalies 12`, yielding **114,063** valid events in `raw.events` after deduplicating 3,575 duplicates and dead-lettering 2,362 malformed payloads):

| Scenario | Raw Events | Staging Rows Loaded (`footfall` / `mess` / `reg`) | Fact Rows Built (`footfall` / `mess` / `reg`) | Elapsed Time |
|---|---:|---|---|---:|
| Initial load (Airflow `campus_daily_transform` / host runner) | 114,063 | `68,382` / `28,591` / `17,090` | `1,050` / `336` / `56` | **6.27 s** (host) / **success** (Airflow) |
| Idempotent re-run (`wm_old == wm_new`) | 114,063 | `0` / `0` / `0` | `1,050` / `336` / `56` | **0.34 s** |
| Watermark rewind without truncate (`ON CONFLICT DO NOTHING`) | 114,063 | `0` / `0` / `0` (all 114,063 skipped) | `1,050` / `336` / `56` | **2.41 s** |
| Full clean backfill (truncate staging & facts, reset watermarks) | 114,063 | `68,382` / `28,591` / `17,090` | `1,050` / `336` / `56` | **5.57 s** |

---

## 9. Analytical Query Performance: Raw JSONB vs. Star Schema Marts (Week 3)

Measured via [`benchmarks/query_performance.py`](query_performance.py) across **114,063 rows** spanning 14 IST days (`68,382` footfall, `28,591` mess feedback, `17,090` event registrations). Both queries were verified to return **100% identical rows and aggregate totals** (`equivalence_verified = true`).

### Workload A: Hourly Footfall for `"Central Library Main Gate"` (224 hourly buckets across 14 days)

| Metric | Query 1: Raw Unindexed JSONB (`raw.events`) | Query 2: Star Schema Mart (`marts.fact_footfall_hourly`) | Speedup / Reduction |
|---|---:|---:|---:|
| **Postgres Engine Execution Time** (`EXPLAIN ANALYZE`) | **30.408 ms** | **0.190 ms** | **160.0× faster (99.38% reduction)** |
| **Shared Buffer 8KB Blocks Hit** | `3,225` blocks (~25.8 MB) | `8` blocks (64 KB) | **403.1× fewer page reads** |
| **Client Wall-Clock (Cold)** | 24.90 ms | 2.65 ms | 9.4× faster |
| **Client Wall-Clock (Warm p50, 25 runs)** | **24.76 ms** | **0.85 ms** | **29.1× faster (96.6% reduction)** |
| **Client Wall-Clock (Warm p95, 25 runs)** | 26.79 ms | 1.14 ms | 23.5× faster |

### Workload B: Daily Hostel Mess Ratings for `"Rajendra Bhawan"` (56 meal-date buckets across 14 days)

| Metric | Query 1: Raw Unindexed JSONB (`raw.events`) | Query 2: Star Schema Mart (`marts.fact_mess_daily`) | Speedup / Reduction |
|---|---:|---:|---:|
| **Postgres Engine Execution Time** (`EXPLAIN ANALYZE`) | **14.758 ms** | **0.115 ms** | **128.3× faster (99.22% reduction)** |
| **Shared Buffer 8KB Blocks Hit** | `3,227` blocks (~25.8 MB) | `7` blocks (56 KB) | **461.0× fewer page reads** |
| **Client Wall-Clock (Cold)** | 15.16 ms | 1.92 ms | 7.9× faster |
| **Client Wall-Clock (Warm p50, 25 runs)** | **16.01 ms** | **0.75 ms** | **21.3× faster (95.3% reduction)** |
| **Client Wall-Clock (Warm p95, 25 runs)** | 19.00 ms | 0.94 ms | 20.2× faster |

---

## 10. FastAPI Serving Latency: Cache Miss vs. Cache Hit (`benchmarks/api_latency.py`)

Measured over real HTTP keep-alive requests from the host to the containerized FastAPI service (`http://localhost:8000`, 50 forced misses + 300 cache hits):

| Endpoint | Rows Returned | HTTP Cache Miss (p50 / p95) | HTTP Cache Hit (p50 / p95) | In-Process `TTLCache` Lookup | End-to-End HTTP Speedup |
|---|---:|---:|---:|---:|---:|
| `GET /api/v1/footfall/hourly` | 224 | `16.90 ms` / `34.49 ms` | **`1.94 ms`** / `2.42 ms` | `< 0.01 ms` (~5 µs) | **8.7× faster** |
| `GET /api/v1/mess/ratings` | 56 | `15.47 ms` / `23.29 ms` | **`1.59 ms`** / `1.95 ms` | `< 0.01 ms` (~5 µs) | **9.7× faster** |

*Note:* Cache-miss time is dominated by opening a new Postgres connection per request (~12–13 ms across Docker TCP); in production, `psycopg_pool.ConnectionPool` would bring misses down to ~2–3 ms while `TTLCache` serves repeated reads in **1.6–1.9 ms** over HTTP with zero DB load.

---

## 11. ML Anomaly Detection Evaluation against Planted Ground Truth (`ml/evaluate.py`)

Evaluated across **1,050 location-hours** (6 campus locations × 14 days) containing **12 planted ground-truth anomalies** (`8` crowd surges including off-peak/weekend LHC exams + `4` stuck directional sensors; base rate = `1.14%`), at a `2%` alert budget (`21` hours flagged):

| Detector | Average Precision (PR-AUC) | Recall @ 2% Budget | Precision @ 2% Budget | Surges Caught | Stuck Sensors Caught |
|---|---:|---:|---:|---:|---:|
| **Seasonal Robust-Z + `dir_z` `IsolationForest`** (current) | **0.961** | **100.0% (`12/12`)** | **57.1% (`12/21`)** | `8/8` | `4/4` |
| Naive Raw-Totals `IsolationForest` (no seasonality) | 0.729 | 66.7% (`8/12`) | 38.1% (`8/21`) | — (misses off-peak surges) | — |

Scoring + persisting all `1,050` location-hours to `marts.fact_footfall_anomalies` completes in **509 ms**.

---

## Reproducibility

```powershell
# 1. Reproduce Week 1 burst benchmark (100k live events)
Push-Location ingestion
..\.venv\Scripts\python -m campus_pipeline.simulator --count 100000 --rate 0 --seed 42
..\.venv\Scripts\python -m campus_pipeline.consumer --batch-size 2000 --exit-when-idle 5
Pop-Location

# 2. Reproduce 14-day warehouse, query speedup, API latency & ML evaluation
Push-Location ingestion
..\.venv\Scripts\python -m campus_pipeline.simulator --count 120000 --rate 0 --seed 42 --backfill-days 14 --anomalies 12 --truth-file ..\ml\ground_truth.json
..\.venv\Scripts\python -m campus_pipeline.consumer --batch-size 2000 --exit-when-idle 5
Pop-Location
.\.venv\Scripts\python orchestration\run_pipeline.py
.\.venv\Scripts\python -m ml.anomaly_detection
.\.venv\Scripts\python -m ml.evaluate --truth-file ml\ground_truth.json
.\.venv\Scripts\python benchmarks\query_performance.py
.\.venv\Scripts\python benchmarks\api_latency.py --base-url http://localhost:8000
```
