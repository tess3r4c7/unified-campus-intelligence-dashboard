# 05 — Week 4: ML Anomaly Detection, Master Interview Playbook & Resume Bullets

> **Status:** Complete and verified end-to-end.
> **Locked Resume Title:** `Unified Campus Intelligence Dashboard | Models and Robotics Section (MaRS) | June 2026`
> **All data is SIMULATED (`simulated: true`).** All throughput, latency, speedup, and ML anomaly metrics are measured from real runs on this machine.

---

## Part 1: Lightweight ML Module (`ml/anomaly_detection.py`)

### 1.1 Plain English Explanation

Once hourly campus footfall is aggregated into `marts.fact_footfall_hourly`, campus administrators don't just want static charts — they want automatic alerts when a building experiences an **abnormal crowd surge** (e.g., exam-week rush at Central Library) or a **sensor malfunction** (e.g., a gate counter stuck reporting inflow with zero outflow).

Because we do not have historical ground-truth labels (`is_anomaly = 0/1`), this is an **unsupervised anomaly detection** problem. Our module (`ml/anomaly_detection.py`):
1. Reads hourly footfall facts (`total_in`, `total_out`, `net_flow`, `reading_count`) from `marts.fact_footfall_hourly` grouped by `location_id`.
2. Fits a **per-location `IsolationForest`** (`scikit-learn`) on 4 standardized features (`total_in`, `total_out`, `abs(net_flow)`, and `avg_people_per_tick`) alongside a statistical **per-location inflow `z_score`**.
3. Classifies each location-hour and generates a human-readable `anomaly_reason` (e.g., `"Crowd surge (+2.5σ inflow)"`, `"Abnormal drop (-2.1σ inflow)"`, or `"High net-flow imbalance"`).
4. Persists the results into `marts.fact_footfall_anomalies` via idempotent upsert (`ON CONFLICT (location_id, date_key, hour) DO UPDATE`) and serves them via `GET /api/v1/footfall/anomalies` and the Streamlit dashboard.

```mermaid
flowchart LR
    F[("marts.fact_footfall_hourly\n(location_id, date_key, hour)")] --> G["Group by location_id\n(6 campus locations)"]
    G --> FEAT["Extract 4 Features:\n1. total_in\n2. total_out\n3. abs(net_flow)\n4. (in+out)/reading_count"]
    FEAT --> SCALE["StandardScaler\n(zero mean, unit variance)"]
    SCALE --> IF["IsolationForest\n(n_estimators=100, contamination=0.06)"]
    FEAT --> ZS["Per-Location Inflow Z-Score\nz = (in - μ_loc) / σ_loc"]
    IF & ZS --> COMB["Combine Decision + Reason\n(pred == -1 OR |z| >= 2.2)"]
    COMB --> OUT[("marts.fact_footfall_anomalies\nServed via FastAPI & Streamlit")]
```

### 1.2 Why X and not Y (ML Design Choices)

| Choice | Chosen (X) | Alternative (Y) | Why X and not Y (Interview Defense) |
|---|---|---|---|
| **Algorithm** | **Hybrid `IsolationForest` + Per-Location `Z-Score`** | **Pure Z-Score OR Deep Autoencoder / LSTM** | **Why not pure Z-Score?** A univariate Z-Score on `total_in` only catches volume spikes; it misses multivariate anomalies like a stuck directional sensor where `total_in` is normal but `total_out = 0` (`net_flow` imbalance). **Why not an LSTM/Autoencoder?** Overkill for tabular 4-dimensional hourly aggregates; requires GPU/PyTorch and is a black box. Combining `IsolationForest` (multivariate tree isolation) with `Z-Score` gives both multivariate sensitivity and clear human-readable explanations (`+2.4σ`). |
| **Granularity of Model Fit** | **One model fitted per `location_id`** | **Single global model across all locations** | Central Library naturally has different baseline traffic and variance than Hobbies Club. Fitting per location ensures each building is judged against its *own* baseline distribution rather than flagging the busiest building every hour. |
| **Storage of Predictions** | **Persisted Gold Table (`marts.fact_footfall_anomalies`)** | **Re-fitting `IsolationForest` on every HTTP GET** | Fitting 6 Random/Isolation Forests takes ~45–60 ms of CPU, whereas reading persisted scores from `marts.fact_footfall_anomalies` (or `TTLCache`) takes **< 1 ms** (`0.005 ms` cached). We still support `?refresh=true` on the API endpoint to trigger an on-demand re-fit. |

### 1.3 Complete Important Code Explanation (`ml/anomaly_detection.py`)

```python
features.append([
    float(r["total_in"]),
    float(r["total_out"]),
    abs(float(r["net_flow"])),
    (float(r["total_in"]) + float(r["total_out"])) / max(int(r["reading_count"]), 1),
])
```
- **Domain Feature Engineering**: In addition to raw `total_in` and `total_out`, we engineer `abs(net_flow)` (captures directional imbalance) and `avg_people_per_tick` (distinguishes steady trickle traffic from a sudden mass lecture exit).

```python
scaler = StandardScaler()
x_scaled = scaler.fit_transform(features)
clf = IsolationForest(n_estimators=100, contamination=contamination, random_state=random_state)
preds = clf.fit_predict(x_scaled)          # -1 = outlier, 1 = inlier
raw_scores = clf.decision_function(x_scaled)  # negative values = more anomalous
```
- **How `IsolationForest` works (Memorize this 2-sentence explanation!):**
  *"Isolation Forest isolates observations by randomly selecting a feature and then randomly selecting a split value between the maximum and minimum values of that feature. Because anomalies are few and different, they require significantly fewer random splits (shorter average path length from the root of the binary tree) to be isolated than normal points."*

---

## Part 2: The 30-Second Elevator Pitch (Memorize Word-for-Word)

> *"For the Models and Robotics Section at IIT Roorkee, I architected an end-to-end streaming and batch data engineering platform that processes simulated campus telemetry — library gate footfall, hostel mess ratings, and event registrations. A seeded Python producer streams up to **60,000 events/sec** into **Redpanda**, where a micro-batch consumer validates schemas with **Pydantic v2** at **98k msg/sec**, routes malformed payloads to a **Dead-Letter Queue** with failure headers, and performs idempotent batched upserts into **PostgreSQL** at **6,900 msg/sec** with **zero duplicates on a 100k-message replay**. Downstream, an **Apache Airflow** DAG incrementally transforms raw JSONB data using high-water marks into a **Kimball Star Schema**, which reduced analytical query execution time by **99.5% (188× faster)** and cut buffer page reads by **537×**. Finally, the Gold marts power an **IsolationForest** anomaly detector, a **FastAPI** service with an $O(1)$ LRU+TTL cache, and a 4-tab **Streamlit** dashboard."*

---

## Part 3: The 2-Minute Architectural Walkthrough

Use this structured 4-stage story when an interviewer says *"Walk me through your Unified Campus Intelligence Dashboard project"*:

1. **Stage 1 — Chaos-Injected Streaming Ingestion (Week 1):**
   - "I started by building a deterministic, seeded event simulator (`simulator.py`) that emits three event streams at 50 msg/s in daemon mode or **60,081 msg/s** in burst mode using `acks=all`, `enable.idempotence=true`, and `lz4` batching."
   - "To test real-world failure modes, the simulator deliberately injects **3% duplicate event IDs**, **2% late-arriving events** (up to 48 hours old), and **2% malformed records** across 8 corruption modes (truncated JSON, string-typed integers, naive timestamps, future clock skew, and unhashed roll numbers)."
   - "My consumer (`consumer.py`) pulls micro-batches, validates payloads using a Pydantic v2 discriminated union, flushes bad records to `campus.events.dlq` with original bytes and error headers, and inserts valid rows into `raw.events` using `INSERT ... ON CONFLICT (event_id) DO NOTHING`. Crucially, Kafka offsets are committed **manually and synchronously only after** both the DLQ flush and Postgres transaction commit succeed."

2. **Stage 2 — Medallion Data Warehouse & Incremental ELT (Week 2):**
   - "Inside PostgreSQL, I structured a 3-layer Medallion warehouse: `raw` (Bronze JSONB), `staging` (Silver typed relational tables), and `marts` (Gold Kimball Star Schema with 4 dimension tables and 3 pre-aggregated fact tables)."
   - "An **Apache Airflow** DAG (`campus_daily_transform`) orchestrates 11 tasks: pre-load freshness and volume checks, parallel incremental staging loads using a `staging.watermarks` table tracked on `ingested_at`, a watermark-bounded completeness gate, dimension upserts, fact rebuilds, and a final non-empty mart assertion."

3. **Stage 3 — Serving, Caching & Measured Benchmarks (Week 3):**
   - "On top of the Gold Star Schema, I built a **FastAPI** service with a thread-safe `OrderedDict` LRU+TTL cache (`time.monotonic()`) and a 4-tab **Streamlit** dashboard."
   - "I benchmarked analytical queries across **114,641 raw events**: pre-aggregating into the Star Schema reduced PostgreSQL engine execution time from **25.88 ms to 0.138 ms (187.6× speedup, 99.47% reduction)** for hourly footfall and from **14.31 ms to 0.071 ms (201.5× speedup)** for daily mess ratings, while cutting 8KB shared buffer reads from **3,220 pages down to 6 pages**."

4. **Stage 4 — Unsupervised ML Anomaly Detection (Week 4):**
   - "Finally, I added a `scikit-learn` module (`ml/anomaly_detection.py`) that fits a per-location `IsolationForest` and inflow `z_score` over hourly footfall facts to flag abnormal crowd surges and directional sensor imbalances, persisting scores to `marts.fact_footfall_anomalies`."

---

## Part 4: The 5-Minute Deep-Dive Defense (Tough Interviewer Follow-Ups)

### 1. "Why did you build this locally with Docker instead of using AWS MSK, Glue, and Redshift?"
- **Cost & Reproducibility:** As a student project with ₹0 cloud budget, running Redpanda, Postgres 16, Airflow, FastAPI, and Streamlit via Docker Compose makes the entire architecture 100% reproducible with one command (`docker compose up`).
- **First-Principles Understanding:** Managed cloud services hide failure modes behind checkboxes. By writing the manual offset commit loop, DLQ producer flush, PL/pgSQL watermark functions, and `OrderedDict` TTL cache myself, I can explain the exact mechanics of at-least-once delivery, `fsync` batching bottlenecks, and watermark boundary conditions.
- **Zero-Code Cloud Portability:** Because Redpanda speaks the native Kafka wire protocol and every connection string is environment-variable driven (`config.py`), migrating to AWS MSK + RDS PostgreSQL requires changing only `.env` variables.

### 2. "Walk me through how you achieve Effectively-Once delivery without Two-Phase Commit (2PC)."
- Distributed 2PC (`XA transactions`) between Kafka and PostgreSQL is slow and brittle.
- Instead, I combine **At-Least-Once consumption** with an **Idempotent Sink**:
  1. Auto-commit is disabled (`enable.auto.commit=False`).
  2. For each batch, the consumer first flushes invalid records to `campus.events.dlq` (`dlq.flush(30)`).
  3. Next, it writes valid records to `raw.events` in a single transaction with `ON CONFLICT (event_id) DO NOTHING`.
  4. **Only after** the database transaction commits does it call `consumer.commit(asynchronous=False)`.
- **Crash Proof:** If the consumer crashes before step 4, the next consumer instance re-reads the uncommitted batch from Redpanda. When it re-executes step 3, Postgres's primary key index on `event_id` turns every already-inserted row into a no-op. I proved this empirically by rewinding consumer offsets to `0` across 100,000 messages and verifying that **0 duplicate rows** were inserted.

### 3. "How do you handle a broker outage or a 'poison pill' message?"
- **Poison Pill (Malformed Message):** A single corrupt JSON message or schema violation never crashes the consumer loop or blocks the partition. `to_row()` catches `ValueError` (both `JSONDecodeError` and `pydantic.ValidationError`), attaches the exception string, source topic, partition, and offset as Kafka headers, and routes the raw bytes to `campus.events.dlq`.
- **Broker Outage / Backpressure:**
  - *Producer side:* `produce()` writes to `librdkafka`'s local buffer. If the broker is down or slow and the buffer fills up, `produce()` raises `BufferError`. We catch `BufferError` and block on `producer.poll(0.5)` to apply backpressure instead of dropping data or crashing with OOM.
  - *Consumer side:* If the DLQ flush times out (`dlq.flush(30) > 0`) or Postgres is down, the consumer raises a `RuntimeError` **before** calling `consumer.commit()`, preserving the offset so the batch is retried once the broker/DB recovers.

### 4. "Why did your partition distribution have skew, and how would you fix it in production?"
- **What happened:** Across 100,000 messages and 6 partitions, Partition 1 received **0 messages (0%)** while Partition 2 received **33,878 messages (33.9%)**.
- **Root cause:** `librdkafka` hashes the message key (`murmur2` / `crc32` modulo 6). Because our campus domain has only **16 distinct entity keys** (6 locations + 6 hostels + 4 campus events), 16 is too small a sample size for uniform modulo hashing across 6 buckets (by the Pigeonhole / Birthday paradox, hash collisions cluster keys unevenly).
- **Production fixes:**
  1. **Composite High-Cardinality Key:** Key by `f"{location}:{sensor_gate_id}"` (hundreds of distinct keys hash evenly across 6 partitions).
  2. **Round-Robin / Sticky Partitioning (`key=None`):** Since our downstream analytics (`SUM(count)`, `AVG(rating)`) are **commutative and associative**, strict per-location ordering in Kafka isn't even required! Passing `key=None` uses `librdkafka`'s sticky partitioner to distribute batches evenly (16.6% per partition).

### 5. "Why PostgreSQL for `raw.events` instead of S3/Parquet (Data Lake) or ClickHouse?"
- **Scale vs. Operational Simplicity:** At campus scale ($10^5$–$10^7$ events), PostgreSQL 16 handles both transactional deduplication (`ON CONFLICT (event_id) DO NOTHING` via B-tree PK index) and relational star-schema joins in a single ACID engine.
- **Why S3/Parquet or ClickHouse don't deduplicate easily:** Object stores (S3) and columnar OLAP engines (`ClickHouse MergeTree`) are append-optimized and do not enforce synchronous primary-key uniqueness at insert time (`ReplacingMergeTree` deduplicates only asynchronously during background merges). Using Postgres gave us strict, immediate deduplication for our replay proof while keeping laptop RAM usage low.

---

## Part 5: Master Numbers Cheat Sheet (Review 5 Mins Before Interview)

| Stage / Component | Metric | Verified Number | Context / Why It Matters |
|---|---|---|---|
| **Producer (`simulator.py`)** | Burst Throughput | **60,081 msg/s** | `100k` msgs in `1.66 s` (`lz4`, `linger.ms=10`, `acks=all`) |
| **Schema (`schemas.py`)** | Validation-Only Speed | **97,771 msg/s** | `100k` msgs in `1.02 s` (proves Pydantic is 25× faster than DB sink) |
| **Consumer (`consumer.py`)** | Batch-100 → 500 → 2000 | **1,068 → 3,896 → 6,886 msg/s** | **6.4× speedup** by amortizing Postgres `COMMIT` `fsync` |
| **Pipeline Latency** | Steady-State (200 msg/s) | **p50: 725 ms \| p95: 1,214 ms** | Measured via `ingested_at - kafka_ts` |
| **Idempotency Replay** | 100k Offset Rewind to 0 | **0 duplicate rows** | `94,928` valid rows unchanged; `2,957` dupes + `2,115` DLQ |
| **Partition Skew** | 16 Keys on 6 Partitions | **P1: 0% \| P2: 33.9%** | Hash collision skew from low key cardinality (16 keys) |
| **Airflow / ELT (`Week 2`)** | Incremental 95k Load | **5.54 s** (114,641 total rows) | Watermark-based (`ingested_at > wm_old AND <= wm_new`) |
| **Star Schema Speedup (`Week 3`)** | Hourly Footfall Query | **25.88 ms → 0.138 ms (187.6×)** | **99.47% engine latency reduction**; `3,220` → `6` buffer pages |
| **Star Schema Speedup (`Week 3`)** | Daily Mess Query | **14.31 ms → 0.071 ms (201.5×)** | **99.50% engine latency reduction**; `3,222` → `4` buffer pages |
| **Client Wall-Clock (`Week 3`)** | Warm p50 (Host → Docker) | **23.74 ms → 0.88 ms (27.0×)** | Includes ~0.70 ms local TCP loopback overhead |
| **FastAPI `TTLCache`** | Cache Hit Latency | **0.005 ms (5 µs)** | Bounded `OrderedDict` (`max_size=256`, `TTL=30s`) |

---

## Part 6: Placement Resume Bullets (Character-Count Verified)

**Locked Project Header:**
`Unified Campus Intelligence Dashboard | Models and Robotics Section (MaRS) | June 2026`

### Option A: Five 1-Line Bullets (5 Lines Total — Every Line Strictly 111–114 Characters)

| # | Resume Bullet Text | Exact Char Count |
|---|---|---:|
| 1 | `Architected a streaming ETL pipeline ingesting 60k simulated events/s via Redpanda, Pydantic v2, and PostgreSQL.` | **112 chars** |
| 2 | `Engineered an idempotent consumer with DLQ routing and batched upserts, reaching 6.9k msg/s with 0 replay dupes.` | **112 chars** |
| 3 | `Modeled a Kimball Star Schema orchestrated by Airflow DAGs with watermarks, cutting query latency by 99.5% (188x).` | **114 chars** |
| 4 | `Reduced PostgreSQL buffer reads 537x (3,220 to 6 pages) via pre-aggregated facts, verified across 114k+ records.` | **112 chars** |
| 5 | `Served analytics via FastAPI with O(1) LRU+TTL caching (5 us hit) and IsolationForest anomaly alerts in Streamlit.` | **114 chars** |

*(Tip: If you want a 4-line section instead of 5, use Bullets 1, 2, 3, and 5!)*

### Option B: One 2-Line Bullet + Three 1-Line Bullets (5 Lines Total)

| # | Type | Resume Bullet Text | Exact Char Count |
|---|---|---|---:|
| 1 | **2-Line Bullet** | `Architected an end-to-end streaming ETL pipeline ingesting 60k simulated events/s via Redpanda and Pydantic v2, using manual offset commits and batched PostgreSQL upserts to hit 6.9k msg/s with 0 duplicates on 100k replay.` | **223 chars** |
| 2 | **1-Line Bullet** | `Modeled a Kimball Star Schema orchestrated by Airflow DAGs with watermarks, cutting query latency by 99.5% (188x).` | **114 chars** |
| 3 | **1-Line Bullet** | `Reduced PostgreSQL buffer reads 537x (3,220 to 6 pages) via pre-aggregated facts, verified across 114k+ records.` | **112 chars** |
| 4 | **1-Line Bullet** | `Served analytics via FastAPI with O(1) LRU+TTL caching (5 us hit) and IsolationForest anomaly alerts in Streamlit.` | **114 chars** |

---

## Part 7: Verification Guide for Phase 4

```powershell
# 1. Run the IsolationForest + Z-Score anomaly detection module and persist to Postgres
.\.venv\Scripts\python -m ml.anomaly_detection --contamination 0.06

# 2. Verify persisted anomalies in PostgreSQL
docker compose exec -T postgres psql -U campus -d campus -c "
SELECT dl.location_name, a.date_key, a.hour, a.total_in, a.net_flow, a.z_score, a.anomaly_score, a.anomaly_reason
  FROM marts.fact_footfall_anomalies a
  JOIN marts.dim_location dl USING (location_id)
 WHERE a.is_anomaly = TRUE
 ORDER BY a.anomaly_score ASC
 LIMIT 10;"

# 3. Run the complete 18-test pytest suite (Weeks 1–4)
Push-Location ingestion
..\.venv\Scripts\python -m pytest -v
Pop-Location
```
