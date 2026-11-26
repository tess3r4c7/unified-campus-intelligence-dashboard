# 04 — Week 3: Analytical Serving Layer, Dashboard, CI/CD & Query Benchmarks

> **Status:** Completed, tested (`17/17` pytest passed), and benchmarked on **114,641** events.
> **All data is SIMULATED.** Every source event originates from `simulator.py` with `simulated: true`. All query latencies, buffer page reads, and speedup factors below are measured from real PostgreSQL executions on this machine.

---

## 1. Plain English Explanation

In Weeks 1 and 2, we ingested raw events from Redpanda into `raw.events` and transformed them into a Gold Star Schema (`marts.dim_*` and `marts.fact_*`).
**Week 3 exposes this warehouse to end users and proves — with hard numbers — why the Star Schema and caching layer matter:**

1. **Analytical Serving API ([`serving/api/main.py`](../serving/api/main.py)):** A FastAPI service that queries the Gold Star Schema (`marts.*`), wraps responses in a thread-safe **bounded LRU + TTL in-memory cache (`TTLCache`)**, and exposes clean REST endpoints for hourly footfall, daily mess ratings, event registration funnels, and pipeline observability.
2. **Interactive Campus Intelligence Dashboard ([`serving/dashboard/app.py`](../serving/dashboard/app.py)):** A 4-tab Streamlit visual analytics suite (Library & Gate Footfall heatmaps, Hostel Mess Quality leaderboard, MaRS Event Registration funnel, and Pipeline Health + Live Query Speedup tester) that queries FastAPI and automatically falls back to direct PostgreSQL if the API container is offline.
3. **Query Performance Benchmark ([`benchmarks/query_performance.py`](../benchmarks/query_performance.py)):** Directly compares computing analytical metrics on the fly from `raw.events` (unindexed `JSONB`) vs. querying our pre-aggregated Star Schema (`marts.fact_*`), verifying **100% result equivalence** while measuring both PostgreSQL internal engine execution time (`EXPLAIN (ANALYZE, BUFFERS)`) and client wall-clock percentiles (`cold`, `p50`, `p95`).
4. **Continuous Integration ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml)):** A GitHub Actions pipeline that compiles all Python modules, runs `ruff` linting, and executes the `pytest` suite on every push and pull request.

### Serving & Caching Architecture

```mermaid
flowchart LR
    subgraph Storage ["1. PostgreSQL Medallion Warehouse"]
        RAW[("raw.events\n114,641 rows\nJSONB (3,220 pages)")]
        MARTS[("marts.fact_* + dim_*\n356 footfall / 81 mess rows\nB-Tree Indexed (4–6 pages)")]
    end

    subgraph API ["2. FastAPI Serving Layer (port 8000)"]
        TTL["TTLCache (OrderedDict + Lock)\nmax_size=256 | TTL=30s\nHit: ~0.005 ms"]
        ENDPOINTS["REST Endpoints\n/api/v1/footfall/hourly\n/api/v1/mess/ratings\n/api/v1/events/registrations\n/api/v1/pipeline/metrics"]
    end

    subgraph UI ["3. Streamlit Dashboard (port 8501)"]
        T1["Tab 1: Footfall Heatmap\n& Hourly Flow"]
        T2["Tab 2: Bhawan Mess\nLeaderboard & Matrix"]
        T3["Tab 3: MaRS Event\nSignup Funnel"]
        T4["Tab 4: Pipeline Health\n& Live Speedup Benchmark"]
    end

    RAW -.->|"Week 2 Airflow DAG\n(Incremental ELT)"| MARTS
    MARTS -->|"Cache Miss (~0.88 ms client /\n0.14 ms PG engine)"| ENDPOINTS
    TTL <-->|"Cache Hit (~0.005 ms)"| ENDPOINTS
    ENDPOINTS -->|"JSON + query_ms + cached flag"| T1 & T2 & T3 & T4
```

### Request Lifecycle with Bounded LRU + TTL Cache

```mermaid
sequenceDiagram
    participant U as Streamlit / Client
    participant A as FastAPI Endpoint
    participant C as TTLCache (In-Memory)
    participant P as PostgreSQL (marts.*)

    U->>A: GET /api/v1/footfall/hourly?location=Central+Library+Main+Gate
    A->>C: cache.get("footfall:Central Library Main Gate:None:None:None")
    alt Cache Hit (age < 30s)
        C-->>A: Return cached rows (move key to MRU end)
        A-->>U: 200 OK {cached: true, query_ms: 0.005, data: [...]}
    else Cache Miss or Expired
        C-->>A: None (increment misses)
        A->>P: SELECT ... FROM marts.fact_footfall_hourly JOIN marts.dim_location
        P-->>A: 59 rows (Index Scan, 6 buffer blocks, 0.138 ms engine time)
        A->>C: cache.set(key, rows) (evict oldest LRU key if len > 256)
        A-->>U: 200 OK {cached: false, query_ms: 0.88, data: [...]}
    end
```

---

## 2. Deep Architectural Rationale ("Why X and not Y")

| Decision | Chosen (X) | Alternative (Y) | Why X and not Y (Interview Defense) |
|---|---|---|---|
| **Analytical Query Target** | **Pre-Aggregated Star Schema (`marts.fact_*`)** | **Direct Queries on `raw.events` JSONB** | Querying `raw.events` directly forces Postgres to sequentially scan **3,220 8KB pages (~25.7 MB)**, parse UTF-8 JSON strings (`jsonb_extract_path_text`), cast strings to integers on the fly, and hash-aggregate 68,871 rows on every request (`25.88 ms`). Querying `marts.fact_footfall_hourly` touches only **6 8KB pages (48 KB)** (`0.138 ms`), achieving a **187.6× engine speedup (99.47% latency reduction)**. |
| **API + Caching Layer** | **FastAPI + Bounded In-Memory `TTLCache`** | **Direct DB Queries from Streamlit / Redis Cluster** | **Why an API in front of Streamlit?** Decouples analytical consumers (web apps, mobile apps, ML scripts, Streamlit) from database credentials and SQL schemas. **Why in-memory `TTLCache` instead of Redis?** Our marts update once per batch run (or every few minutes), and there is a single API service. An in-process `OrderedDict` LRU+TTL cache eliminates network serialization overhead entirely (`5 µs` hit latency) and saves ~100 MB of Docker RAM compared to an extra Redis container, while still demonstrating key caching primitives (TTL expiration, bounded LRU eviction, thread safety). |
| **Clock for Cache TTL** | **`time.monotonic()`** | **`time.time()` (Wall Clock)** | `time.time()` uses the system wall clock, which can jump backward or forward when NTP (Network Time Protocol) adjusts the OS clock or during leap seconds. A backward jump would make cached entries live much longer than their TTL; a forward jump would prematurely expire everything. `time.monotonic()` is guaranteed by the OS kernel to only move forward at a constant rate. |
| **Dashboard Framework** | **Streamlit + Plotly (`serving/dashboard/app.py`)** | **Next.js / React Custom Frontend** | This is a Data Engineering & Backend Systems project. Building a React frontend spends 60% of development time on CSS, state management, and boilerplate instead of data modeling, orchestration, and benchmarking. Streamlit + Plotly delivers interactive heatmaps, leaderboards, and live pipeline telemetry in ~260 lines of pure Python. |
| **Benchmark Methodology** | **Dual Measurement (`EXPLAIN (ANALYZE, BUFFERS)` + Client Cold/Warm Percentiles)** | **Single `time.time()` around one query** | A single client-side timer mixes TCP socket latency, Python object deserialization, and cold OS disk cache effects. By recording both **Postgres internal engine execution time + shared buffer page hits** (`EXPLAIN (ANALYZE, BUFFERS)`) and **25 warm client iterations (`p50`, `p95`)**, we can explain *both* the database engine speedup (**187.6×–201.5×**) and the end-to-end client speedup (**27.0×–29.2×**). |

---

## 3. Simulated vs. Real & Verified Benchmark Results (THE HERO METRIC)

### What is Simulated vs. Real
- **Simulated:** The 114,641 campus events inside `raw.events`.
- **Real (Built, Tested & Measured):**
  - FastAPI application (`serving/api/main.py`) with 6 endpoints and thread-safe `TTLCache`.
  - Streamlit 4-tab dashboard (`serving/dashboard/app.py`) with resilient API-first + direct-DB fallback.
  - Benchmark suite (`benchmarks/query_performance.py`) verifying mathematical equivalence and measuring engine + client latencies across **114,641 raw events** (`68,871` footfall, `28,752` mess feedback, `17,018` event registrations).
  - GitHub Actions CI workflow (`.github/workflows/ci.yml`) and 17 automated `pytest` tests.

### Verified Query Performance Benchmark (`benchmarks/query_performance.py`)

#### Workload 1: Hourly Footfall for `"Central Library Main Gate"` (59 hourly buckets returned)
- **Result Equivalence:** `assert raw_rows == mart_rows` passed (`59` rows, identical `total_in`, `total_out`, `net_flow`, `reading_count`).

| Metric | Query 1: Raw JSONB Scan (`raw.events`) | Query 2: Star Schema Mart (`marts.fact_footfall_hourly`) | Measured Improvement |
|---|---:|---:|---:|
| **Query Plan** | `HashAggregate` → `Seq Scan on raw.events` | `Sort` → `Hash Join` (`dim_location` ⋈ `fact_footfall_hourly`) | Eliminates full table scan & JSON parsing |
| **Shared Buffer Pages Read (8 KB each)** | **3,220 pages** (`25.76 MB`) | **6 pages** (`48 KB`) | **536.7× fewer memory pages touched** |
| **Postgres Engine Execution Time** | **25.883 ms** | **0.138 ms** | **187.6× faster (99.47% latency reduction)** |
| **Client Wall-Clock (Cold 1st run)** | 23.56 ms | 2.57 ms | **9.2× faster** |
| **Client Wall-Clock (Warm p50, 25 runs)** | **23.74 ms** | **0.88 ms** | **27.0× faster (96.3% latency reduction)** |
| **Client Wall-Clock (Warm p95, 25 runs)** | 30.74 ms | 1.19 ms | **25.8× faster** |
| **FastAPI In-Memory `TTLCache` Hit** | — | **0.005 ms** (`5 µs`) | **>4,700× faster than raw query** |

#### Workload 2: Daily Hostel Mess Ratings for `"Rajendra Bhawan"` (12 meal-date buckets returned)
- **Result Equivalence:** `assert raw_rows == mart_rows` passed (`12` rows, identical `avg_rating`, `rating_count`, `min_rating`, `max_rating`).

| Metric | Query 1: Raw JSONB Scan (`raw.events`) | Query 2: Star Schema Mart (`marts.fact_mess_daily`) | Measured Improvement |
|---|---:|---:|---:|
| **Shared Buffer Pages Read (8 KB each)** | **3,222 pages** (`25.78 MB`) | **4 pages** (`32 KB`) | **805.5× fewer memory pages touched** |
| **Postgres Engine Execution Time** | **14.310 ms** | **0.071 ms** | **201.5× faster (99.50% latency reduction)** |
| **Client Wall-Clock (Cold 1st run)** | 17.71 ms | 1.48 ms | **12.0× faster** |
| **Client Wall-Clock (Warm p50, 25 runs)** | **16.91 ms** | **0.58 ms** | **29.2× faster (96.6% latency reduction)** |
| **Client Wall-Clock (Warm p95, 25 runs)** | 20.22 ms | 0.82 ms | **24.7× faster** |

---

## 4. Complete Important Code Explanation (Memorize for Interviews)

### File 1: [`serving/api/main.py`](../serving/api/main.py)

#### A. Bounded LRU + TTL Cache (`TTLCache`)
```python
class TTLCache:
    def __init__(self, ttl_seconds: float = 30.0, max_size: int = 256) -> None:
        self.ttl_seconds = ttl_seconds
        self.max_size = max_size
        self._store: OrderedDict[str, tuple[float, Any]] = OrderedDict()
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0
```
- **Data Structure (`OrderedDict`)**: Exactly like the classic LeetCode #146 *LRU Cache* problem! In Python, `collections.OrderedDict` is a hash map combined with a doubly-linked list, supporting $O(1)$ lookup, $O(1)$ `move_to_end(key)` (marking a key as most-recently-used), and $O(1)$ `popitem(last=False)` (evicting the least-recently-used key from the head).
- **Thread Safety (`threading.Lock()`)**: FastAPI runs synchronous endpoints in a worker threadpool (`anyio.to_thread`). Wrapping dictionary mutations (`move_to_end`, `del`, `popitem`) inside `with self._lock:` prevents race conditions (`RuntimeError: OrderedDict mutated during iteration`).

```python
    def get(self, key: str) -> Optional[Any]:
        now = time.monotonic()
        with self._lock:
            if key not in self._store:
                self.misses += 1
                return None
            expires_at, value = self._store[key]
            if now >= expires_at:
                del self._store[key]
                self.misses += 1
                return None
            self._store.move_to_end(key)
            self.hits += 1
            return value
```
- **Lazy Expiration**: Instead of spawning a background thread to scan and delete expired keys, we store `expires_at = time.monotonic() + self.ttl_seconds` alongside the value. On `get(key)`, if `now >= expires_at`, we delete the key immediately and count a cache miss. And if the cache fills up before an expired key is read again, `set()` evicts old keys from the front via `self._store.popitem(last=False)`.

#### B. Parameterized Optional Filtering in SQL
```python
WHERE (%s::text IS NULL OR dl.location_name = %s)
  AND (%s::date IS NULL OR f.date_key = %s)
  AND (%s::date IS NULL OR f.date_key >= %s)
  AND (%s::date IS NULL OR f.date_key <= %s)
```
- **Why this pattern?** API query parameters (`location`, `date`, `start_date`, `end_date`) are optional (`None` by default). Instead of concatenating SQL strings dynamically in Python (which risks SQL injection), we pass `(location, location, ...)` as bound parameters. When `location` is `None`, `%s::text IS NULL` evaluates to `TRUE` and short-circuits the filter; when `location` is `"Central Library Main Gate"`, Postgres filters by `dl.location_name = 'Central Library Main Gate'`.

---

### File 2: [`benchmarks/query_performance.py`](../benchmarks/query_performance.py)

```python
def explain_analyze(conn: psycopg.Connection, sql: str, params: tuple) -> dict:
    with conn.cursor() as cur:
        cur.execute(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}", params)
        plan = cur.fetchone()[0][0]
        top = plan["Plan"]
        return {
            "node_type": top.get("Node Type"),
            "planning_ms": round(plan.get("Planning Time", 0.0), 3),
            "execution_ms": round(plan.get("Execution Time", 0.0), 3),
            "shared_hit_blocks": top.get("Shared Hit Blocks", 0),
            "shared_read_blocks": top.get("Shared Read Blocks", 0),
        }
```
- **`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`**: Instructs PostgreSQL to actually execute the query, instrument every plan node, count how many 8KB pages were read from the shared buffer cache (`Shared Hit Blocks`) or disk (`Shared Read Blocks`), and return the structured execution tree as JSON.
- **Result Equivalence Assertion (`assert raw_ff["_raw_rows"] == mart_ff["_raw_rows"]`)**: Proves that the 187.6× speedup is not an approximation — the Star Schema mart returns the exact same numbers as scanning raw JSONB.

---

### File 3: [`serving/dashboard/app.py`](../serving/dashboard/app.py)

```python
def fetch_api_or_db(endpoint: str, fallback_sql: str, params: tuple = ()) -> dict[str, Any]:
    try:
        with httpx.Client(timeout=3.0) as client:
            resp = client.get(f"{API_BASE_URL}{endpoint}")
            resp.raise_for_status()
            payload = resp.json()
            payload["source_mode"] = "FastAPI"
            return payload
    except Exception:
        # Automatic graceful degradation to direct PostgreSQL query
```
- **Graceful Degradation (API-First with Direct-DB Fallback)**: In normal operation, Streamlit calls FastAPI (`http://localhost:8000`) to benefit from the shared `TTLCache` and displays whether the response was a `TTL Cache Hit` or `Postgres Index Scan`. If the developer runs Streamlit standalone without starting FastAPI, it seamlessly falls back to querying Postgres directly.

---

## 5. Comprehensive Interview Q&A (Beginner → Deep System Design)

### Q1 (Beginner): How did your Star Schema reduce query latency by 99.5% (188×–201× engine speedup)?
**Answer:**
When querying `raw.events` directly, PostgreSQL has to perform four expensive operations on every request:
1. **Sequential Heap Scan:** Read **3,220 8KB pages (~25.8 MB)** containing all 114,641 raw events across all event types.
2. **JSONB Parsing:** Parse UTF-8 JSON keys (`location`, `direction`, `count`) on every row using `jsonb_extract_path_text`.
3. **Runtime Type Casting:** Convert string numbers (`"12"`) into 32-bit integers (`::integer`) tens of thousands of times.
4. **On-the-fly Grouping:** Hash-aggregate 68,871 footfall rows down to 59 hourly buckets (`25.88 ms`).

By contrast, `marts.fact_footfall_hourly` has already paid the JSON extraction, casting, and aggregation cost once during the daily batch load. At read time, Postgres reads only **6 8KB pages (48 KB)** — a **536× reduction in memory I/O** — and finishes in **0.138 ms** (a **187.6× engine speedup**).

---

### Q2 (Intermediate): Why is the PostgreSQL internal engine speedup 187.6× (`25.88 ms → 0.138 ms`), whereas the client-side wall-clock speedup is 27.0× (`23.74 ms → 0.88 ms`)?
**Answer:**
This is a classic **Amdahl's Law** and network/IPC overhead observation:
- Inside the PostgreSQL engine (`EXPLAIN ANALYZE`), query time dropped from `25.88 ms` to `0.138 ms` (**187.6×**).
- However, from the Python client on the Windows host talking to the Dockerized Postgres container over local TCP (`localhost:5433`), every query incurs a fixed **~0.70 ms round-trip overhead** (TCP loopback across the Docker virtual network + `psycopg` cursor result serialization).
- When the database query takes `25.88 ms`, a `0.70 ms` network overhead is negligible (<3%). When the database query drops to `0.138 ms`, that `0.70 ms` network round-trip becomes 85% of the total `0.88 ms` wall-clock time!
- And when our FastAPI **in-memory `TTLCache`** serves the request (`0.005 ms`), we eliminate that TCP hop to Postgres completely.

---

### Q3 (Intermediate): Walk me through how you implemented your `TTLCache`. Why use `OrderedDict` and `time.monotonic()`?
**Answer:**
I implemented `TTLCache` using `collections.OrderedDict` protected by a `threading.Lock`:
- **Why `OrderedDict`?** If a cache only has a TTL (time-to-live) without a maximum size limit (`max_size`), an attacker or a burst of unique query filter combinations (`?location=a`, `?location=b`, ...) could cause unbounded memory growth (an OOM crash). `OrderedDict` acts as a hash map plus doubly-linked list: on every `get()` or `set()`, `move_to_end(key)` marks the key as most-recently-used in $O(1)$ time, and if `len > max_size` (256), `popitem(last=False)` evicts the least-recently-used key from the head in $O(1)$ time.
- **Why `time.monotonic()`?** Unlike `time.time()`, `time.monotonic()` cannot jump backward or forward if the OS synchronizes its clock via NTP.

---

### Q4 (Deep System Design): What is a "Cache Stampede" (Thundering Herd), and how would you prevent it in your API if 5,000 students open the dashboard at the exact second the 30-second TTL expires?
**Answer:**
A **cache stampede** happens when a hot cache key expires and hundreds of concurrent requests simultaneously see a cache miss and fire the exact same query at PostgreSQL at the same millisecond.
Three production ways to prevent it:
1. **Per-Key Singleflight / Mutex Locking (Request Coalescing):** When key $K$ misses, the first request acquires a per-key lock (`locks[K]`) to query Postgres while the other 499 concurrent requests for key $K$ wait on that lock and read the newly populated cache value once the first request finishes.
2. **Stale-While-Revalidate (Soft TTL + Hard TTL):** Serve slightly stale cached data immediately (`soft_ttl = 30s`, `hard_ttl = 60s`) while triggering a single background refresh task to update the key asynchronously.
3. **Event-Driven Cache Warming:** Since our Gold marts only change when the Airflow DAG finishes, the DAG's final task can call `POST /api/v1/cache/clear` followed by pre-warming the top endpoints.

---

### Q5 (Deep System Design): Why not use PostgreSQL Materialized Views (`CREATE MATERIALIZED VIEW`) instead of explicit `marts.fact_*` tables?
**Answer:**
Materialized views are great for simple prototypes, but explicit Star Schema tables (`marts.fact_*`) are better for production data engineering for three reasons:
1. **Incremental Updates:** A PostgreSQL `REFRESH MATERIALIZED VIEW` always recomputes the entire view from scratch. With explicit `marts.fact_*` tables, as data grows to hundreds of millions of rows, we can change our PL/pgSQL function to incrementally `INSERT ... ON CONFLICT DO UPDATE` only the last 2 days of partitions without changing the table schema or downstream API queries.
2. **Explicit Foreign Keys & Constraints:** PostgreSQL materialized views cannot have `PRIMARY KEY`, `FOREIGN KEY REFERENCES marts.dim_*`, or `CHECK` constraints defined on them (only unique indexes). Explicit tables enforce strict relational integrity at the database level.
3. **Audit Columns & ML Enrichments:** Explicit fact tables allow us to add columns updated by downstream processes (or join against ML anomaly tables in Week 4).

---

## 6. Verification Guide (Run & Inspect Yourself)

```powershell
# 1. Install serving dependencies into the local virtualenv
.\.venv\Scripts\pip install -r serving\requirements.txt

# 2. Run the full 17-test pytest suite (Week 1 + Week 2 + Week 3)
Push-Location ingestion
..\.venv\Scripts\python -m pytest -v
Pop-Location

# 3. Run the Raw JSONB vs. Star Schema Query Performance Benchmark
.\.venv\Scripts\python benchmarks\query_performance.py

# 4. Start the FastAPI server locally (Terminal 1)
.\.venv\Scripts\python -m uvicorn serving.api.main:app --port 8000

# 5. Start the Streamlit Dashboard locally (Terminal 2)
.\.venv\Scripts\python -m streamlit run serving\dashboard\app.py --server.port 8501
```

Or run everything in Docker:
```powershell
docker compose up -d --build postgres api dashboard
```
- **FastAPI Interactive Swagger Docs:** http://localhost:8000/docs
- **Streamlit Campus Intelligence Dashboard:** http://localhost:8501
