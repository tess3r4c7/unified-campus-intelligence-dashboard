# Benchmark Results

> **All numbers are from real runs, not estimates.**
> Data is **simulated** — no real campus data.
> Benchmarks were run on the host (not inside Docker) against containerized Redpanda and Postgres.

## Environment

| Component | Details |
|---|---|
| CPU | AMD Ryzen 5 5600H, 6 cores / 12 threads |
| RAM | 16 GB |
| OS | Windows, Docker Desktop 29.7.2, Compose v5.5.0 |
| Python | 3.13.1 (host, single process) |
| Redpanda | v24.2.7, dev-container mode, smp=1, 1 GB RAM, single node |
| Postgres | 16-alpine, default config, host port 5433 |
| Key libraries | confluent-kafka 2.16.0, psycopg 3.3.6, pydantic 2.14.1 |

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

Measured across `raw.events` → `staging.*` (watermark-based incremental load) → `marts.*` (Kimball Star Schema rebuild):

| Scenario | Raw Events | Staging Rows Loaded (`footfall` / `mess` / `reg`) | Fact Rows Built (`footfall` / `mess` / `reg`) | Elapsed Time |
|---|---:|---|---|---:|
| Incremental load (11,685 new rows) | 19,593 | `7,045` / `2,893` / `1,747` | `181` / `73` / `16` | **0.25 s** (host) / **1.89 s** (Airflow) |
| Idempotent re-run (`wm_old == wm_new`) | 19,593 | `0` / `0` / `0` | `181` / `73` / `16` | **0.14 s** |
| Watermark rewind without truncate (`ON CONFLICT DO NOTHING`) | 19,593 | `0` / `0` / `0` (all 19,593 skipped) | `181` / `73` / `16` | **0.41 s** |
| Full clean backfill (truncate staging & facts, reset watermarks) | 19,593 | `11,809` / `4,834` / `2,950` | `181` / `73` / `16` | **0.91 s** |
| Large incremental batch (+95,048 new rows) | 114,641 | `57,062` / `23,918` / `14,068` | `356` / `81` / `16` | **5.54 s** |

---

## 9. Analytical Query Performance: Raw JSONB vs. Star Schema Marts (Week 3)

Measured via [`benchmarks/query_performance.py`](query_performance.py) on **114,641 rows** in `raw.events` (`68,871` footfall, `28,752` mess feedback, `17,018` event registrations). Both queries were verified to return **100% identical rows and aggregate totals** (`equivalence_verified = true`).

### Workload A: Hourly Footfall for `"Central Library Main Gate"` (59 hourly buckets)

| Metric | Query 1: Raw Unindexed JSONB (`raw.events`) | Query 2: Star Schema Mart (`marts.fact_footfall_hourly`) | Speedup / Reduction |
|---|---:|---:|---:|
| **Postgres Engine Execution Time** (`EXPLAIN ANALYZE`) | **25.883 ms** | **0.138 ms** | **187.6× faster (99.47% reduction)** |
| **Shared Buffer 8KB Blocks Hit** | `3,220` blocks (~25.7 MB) | `6` blocks (48 KB) | **536.7× fewer page reads** |
| **Client Wall-Clock (Cold)** | 23.56 ms | 2.57 ms | 9.2× faster |
| **Client Wall-Clock (Warm p50, 25 runs)** | **23.74 ms** | **0.88 ms** | **27.0× faster (96.3% reduction)** |
| **Client Wall-Clock (Warm p95, 25 runs)** | 30.74 ms | 1.19 ms | 25.8× faster |
| **FastAPI In-Memory TTL Cache Hit** | — | **0.005 ms** (5 µs) | **>4,700× faster than raw** |

### Workload B: Daily Hostel Mess Ratings for `"Rajendra Bhawan"` (12 meal-date buckets)

| Metric | Query 1: Raw Unindexed JSONB (`raw.events`) | Query 2: Star Schema Mart (`marts.fact_mess_daily`) | Speedup / Reduction |
|---|---:|---:|---:|
| **Postgres Engine Execution Time** (`EXPLAIN ANALYZE`) | **14.310 ms** | **0.071 ms** | **201.5× faster (99.50% reduction)** |
| **Shared Buffer 8KB Blocks Hit** | `3,222` blocks (~25.8 MB) | `4` blocks (32 KB) | **805.5× fewer page reads** |
| **Client Wall-Clock (Cold)** | 17.71 ms | 1.48 ms | 12.0× faster |
| **Client Wall-Clock (Warm p50, 25 runs)** | **16.91 ms** | **0.58 ms** | **29.2× faster (96.6% reduction)** |
| **Client Wall-Clock (Warm p95, 25 runs)** | 20.22 ms | 0.82 ms | 24.7× faster |

**Why the Star Schema is ~190–200× faster inside Postgres:**
1. **No Sequential Scan over 114k JSONB blobs:** `raw.events` must read `3,220` 8KB heap pages, parse UTF-8 JSON keys (`jsonb_extract_path_text`), cast strings to integers (`::integer`), and hash-aggregate 68,871 rows on the fly.
2. **Pre-Aggregated Grain + Surrogate Integer Join:** `marts.fact_footfall_hourly` stores pre-computed integers indexed by `(location_id, date_key, hour)`, requiring only **6 buffer pages** (`48 KB` vs `25.7 MB`).

---

## Reproducibility

All burst benchmarks use deterministic seeds (`--seed 42` and `--seed 2026`), which make the RNG deterministic. The label sequence (valid/duplicate/malformed), partition keys, and event IDs are identical across runs. Only `event_ts` varies (it uses the wall clock), but that doesn't affect the counts.

```powershell
# Reproduce the burst benchmark
cd ingestion
..\.venv\Scripts\python -m campus_pipeline.simulator --count 100000 --rate 0 --seed 42
..\.venv\Scripts\python -m campus_pipeline.consumer --exit-when-idle 5

# Reproduce the query performance benchmark
cd ..
.\.venv\Scripts\python orchestration\run_pipeline.py
.\.venv\Scripts\python benchmarks\query_performance.py
```
