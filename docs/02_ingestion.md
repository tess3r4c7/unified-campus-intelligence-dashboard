# 02 — Week 1: Ingestion (simulator → Redpanda → validate → Postgres `raw`)

> **Status:** done and verified end to end on a laptop (see [benchmarks/results.md](../benchmarks/results.md)).
> **All data is SIMULATED.** No real IIT Roorkee data is used. The place names are there only to make the demo readable.

## 1. What this step does (plain English)

Fake campus sensors and forms (library gate counters, mess feedback, MaRS workshop registrations) send events to a
message queue. A loader reads those events and checks each one against a strict schema:
- **Good** events are stored in Postgres exactly once.
- **Bad** events go to a separate "dead-letter" queue together with the reason they failed. Nothing is lost silently.

```mermaid
flowchart LR
    S["simulator.py<br/>(SIMULATED events,<br/>3% dup, 2% malformed)"] -->|"key = location / hostel / event id"| T[("Redpanda topic<br/>campus.events<br/>6 partitions")]
    T --> C["consumer.py<br/>batch of 500"]
    C -->|"valid (pydantic)"| P[("Postgres<br/>raw.events<br/>PK event_id")]
    C -->|"invalid + reason headers"| D[("campus.events.dlq")]
    C -.->|"commit offsets<br/>only after both writes"| T
```

### Files

| File | What it is |
|---|---|
| [simulator.py](../ingestion/campus_pipeline/simulator.py) | Seeded event generator. It deliberately injects duplicates, 8 kinds of malformed records, and late events |
| [schemas.py](../ingestion/campus_pipeline/schemas.py) | The pydantic v2 "contract": an envelope plus a discriminated union over 3 event types |
| [consumer.py](../ingestion/campus_pipeline/consumer.py) | Kafka → validate → DLQ / Postgres, with manual offset commits |
| [config.py](../ingestion/campus_pipeline/config.py) | Every setting comes from an environment variable, with local defaults |
| [001_raw.sql](../sql/init/001_raw.sql) | Creates the `raw` / `staging` / `marts` schemas and the `raw.events` table |
| [docker-compose.yml](../docker-compose.yml) | Redpanda, topic creation, Console UI, Postgres, simulator, consumer |
| [test_pipeline.py](../ingestion/tests/test_pipeline.py) | 9 unit tests: the schema, the injected bad data, reproducibility |
| [batch_sweep.ps1](../benchmarks/batch_sweep.ps1) | Benchmark script that compares consumer batch sizes |

## 2. How one batch is processed

```mermaid
sequenceDiagram
    participant K as Redpanda
    participant C as consumer.py
    participant D as DLQ topic
    participant P as Postgres
    C->>K: consume(500)
    C->>C: json.loads + validate_event() per message
    C->>D: produce invalid (original bytes + error headers)
    C->>D: flush() — wait until DLQ has them
    C->>P: BEGIN; INSERT ... ON CONFLICT (event_id) DO NOTHING; COMMIT
    C->>K: commit offsets (synchronous)
    Note over C,K: Crash before this commit → batch is re-read.<br/>The PK turns the re-insert into a no-op.
```

**The key idea.** Offsets are committed only after the data is safe in both places. The worst case is therefore
"processed twice", never "lost". That is **at-least-once** delivery. The `event_id` primary key makes a second insert a no-op,
so the table ends up **effectively-once**. Section 4 shows this was tested, not just assumed.

### The event contract

```json
{"event_id": "uuid4", "event_type": "footfall", "schema_version": 1,
 "event_ts": "2026-10-20T09:15:00+05:30", "source": "simulator",
 "payload": {"location": "Central Library Main Gate", "direction": "in", "count": 7}}
```

- `event_type` selects which payload model applies (pydantic discriminated union).
- `StrictInt`: the string `"4"` is rejected instead of being silently converted to `4`.
- `AwareDatetime`: timestamps without a timezone are rejected (in India, does that mean IST or UTC?).
- `event_ts` more than 5 minutes in the future is rejected. Late events are **accepted**, because late data is normal.
- `student_hash` must be 16 hex characters. Something that looks like a roll number (`21114001`) is rejected, which keeps
  real IDs out of the system.
- `extra="ignore"`: a producer may **add** a field without breaking the loader. Removing or renaming a field requires `schema_version: 2`.

### The `raw.events` table

| Column | Why it exists |
|---|---|
| `event_id` PK | The dedup key. Duplicates become `ON CONFLICT DO NOTHING` |
| `event_type`, `schema_version`, `event_ts`, `source` | Typed, so later SQL can filter and partition on them |
| `payload` JSONB | The exact payload as sent. The raw layer never "fixes" data |
| `kafka_topic/partition/offset` | Lineage: any row can be traced back to its exact message |
| `kafka_ts`, `ingested_at` | Their difference is the end-to-end latency |

## 3. Why X and not Y

| Choice | Alternative | Why |
|---|---|---|
| **Redpanda** | Apache Kafka | Same Kafka protocol, so the client code is identical. It is a single binary with no ZooKeeper/KRaft setup and about 1 GB RAM, which matters on a 16 GB laptop. Switching to Kafka changes only the broker address. |
| **JSON + pydantic** | Avro/Protobuf + Schema Registry | One producer, one consumer, one team: a registry adds a service without solving any problem here. Pydantic gives readable errors that end up in the DLQ headers. With many teams producing, I would move to a registry with compatibility checks. |
| **JSONB payload in raw** | Typed columns per event type | Raw should be a faithful copy, and adding a field must not require a migration. Typed, cleaned tables belong in `staging` (Week 2). |
| **DLQ as a Kafka topic** | DLQ as a Postgres table | Bad records keep their original bytes and Kafka metadata, and they can be replayed with the same tools. It also keeps garbage out of the warehouse. Trade-off: querying it means using Console or `rpk`, not SQL. |
| **Manual, synchronous commit after the DB write** | Auto-commit | Auto-commit can commit an offset before the row is written. A crash at that moment loses the row. |
| **`ON CONFLICT DO NOTHING`** | Check whether the row exists first | Checking first is a race between two consumers. The PK makes the database itself the judge, atomically. |
| **Key = location / hostel / campus event** | Random key, or student | Events for the same entity land in one partition and stay in order. Section 5 covers the downside (skew). |
| **6 partitions** | 1, or 50 | Partitions set the maximum number of parallel consumers. 6 leaves room to scale on a 12-thread laptop without the overhead of many partitions. |
| **Idempotent producer (`acks=all`)** | `acks=1` | The broker drops duplicates caused by producer *retries*. It does **not** catch an application re-sending the same event; the PK handles that. |
| **One transaction per 500-message batch** | One per row | A commit per row means one fsync per row, which is slow. Section 4 has the measured numbers. |

## 3.5 Complete Important Code Explanation (Memorize for Interviews)

### File 1: [`ingestion/campus_pipeline/schemas.py`](../ingestion/campus_pipeline/schemas.py)
Defines the Pydantic v2 schema contract for all incoming Kafka events.

```python
class _Payload(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)
```
- **`extra="ignore"`**: Forward compatibility. If an upstream producer adds a new optional field (e.g., `sensor_firmware_v`), our consumer ignores the unknown field instead of crashing.
- **`frozen=True`**: Makes validated instances immutable (hashable and safe from accidental mutation in memory).

```python
class MessFeedback(_Payload):
    hostel: str = Field(min_length=1, max_length=80)
    meal: Literal["breakfast", "lunch", "snacks", "dinner"]
    rating: StrictInt = Field(ge=1, le=5)
```
- **`StrictInt`**: By default, Pydantic coerces strings like `"4"` or floats like `4.0` into `int(4)`. `StrictInt` disables type coercion so malformed producer types are caught and sent to the DLQ.
- **`student_hash: str = Field(pattern=r"^[0-9a-f]{16}$")`** (in `EventRegistration`): Enforces a 16-character lowercase hex hash so raw PII (like an 8-digit IITR roll number `21114001`) is rejected at the gate.

```python
class _Envelope(BaseModel):
    event_id: UUID
    schema_version: Literal[1]
    event_ts: AwareDatetime
    source: str = Field(min_length=1, max_length=40)

    @field_validator("event_ts")
    @classmethod
    def not_in_future(cls, value: datetime) -> datetime:
        if value > datetime.now(timezone.utc) + MAX_CLOCK_SKEW:
            raise ValueError("event_ts is in the future")
        return value
```
- **`AwareDatetime`**: Rejects timezone-naive timestamps (`"2026-10-20T10:00:00"`) because without an offset (`+05:30` or `Z`), timestamps are ambiguous across servers.
- **`not_in_future` validator**: Rejects broken sensor clocks more than 5 minutes (`MAX_CLOCK_SKEW`) ahead of UTC now, while allowing late historical events.

```python
CampusEvent = Annotated[
    Union[FootfallEvent, MessFeedbackEvent, EventRegistrationEvent],
    Field(discriminator="event_type"),
]
_adapter = TypeAdapter(CampusEvent)
```
- **Discriminated Union (`discriminator="event_type"`)**: Instead of trying all 3 models sequentially ($O(K)$ validation), Pydantic inspects `event_type` first and validates only the matching payload model in $O(1)$ time, giving clean, specific error messages.
- **`TypeAdapter(CampusEvent)`**: Built once at module import time (Rust-backed `pydantic-core` validator), enabling **97,771 validations/sec**.

---

### File 2: [`ingestion/campus_pipeline/simulator.py`](../ingestion/campus_pipeline/simulator.py)
Generates realistic, deterministic event streams with controlled chaos injection.

```python
"event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4))
```
- **Seeded UUIDv4**: Instead of `uuid.uuid4()` (which uses OS entropy and changes every run), we derive the 128 bits from our seeded `random.Random(seed)` instance. That makes `--seed 42` produce the exact same sequence of `event_id`s across benchmark runs.

```python
recent: deque[tuple[str, bytes]] = deque(maxlen=1000)
if roll < duplicate_rate and recent:
    key, value = rng.choice(recent)
    yield "duplicate", key, value
```
- **Bounded Replay Buffer (`deque(maxlen=1000)`)**: Keeps the last 1,000 valid messages in $O(1)$ ring-buffer memory and randomly re-emits one byte-for-byte (same `event_id`) at `duplicate_rate` (3%) to simulate sensor network retries.

```python
producer = Producer({
    "bootstrap.servers": config.KAFKA_BOOTSTRAP,
    "acks": "all",
    "enable.idempotence": True,
    "linger.ms": 10,
    "compression.type": "lz4",
})
```
- **`acks="all"` + `enable.idempotence=True`**: Broker waits for all in-sync replicas and deduplicates network-level producer retries using a monotonic sequence number per producer session.
- **`linger.ms=10` + `compression.type="lz4"`**: Waits up to 10 ms to batch messages together and compresses the batch with fast LZ4, boosting burst throughput to **60,081 msg/s**.

```python
while True:
    try:
        producer.produce(..., on_delivery=on_delivery)
        break
    except BufferError:
        producer.poll(0.5)
```
- **Backpressure handling**: `produce()` is asynchronous and writes to `librdkafka`'s internal C buffer (`queue.buffering.max.messages`, default 100k). When the broker is slower than the producer, `produce()` raises `BufferError`. Catching it and calling `producer.poll(0.5)` drains delivery acknowledgments and blocks the producer until buffer space frees up.

---

### File 3: [`ingestion/campus_pipeline/consumer.py`](../ingestion/campus_pipeline/consumer.py)
Micro-batch consumer implementing Effectively-Once delivery (`At-Least-Once + Idempotent Sink`).

```python
INSERT_SQL = """
INSERT INTO raw.events (
    event_id, event_type, schema_version, event_ts, source, payload,
    kafka_topic, kafka_partition, kafka_offset, kafka_ts
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""
```
- **`ON CONFLICT (event_id) DO NOTHING`**: Makes Postgres an **idempotent sink**. If an event was already inserted (either a 3% simulator duplicate or a re-read after a consumer crash), Postgres silently ignores the duplicate key without aborting the batch transaction.

```python
msgs = consumer.consume(num_messages=args.batch_size, timeout=1.0)
```
- **`consume(num_messages=500, timeout=1.0)`**: Pulls up to 500 messages at once in a single C call (unlike `poll()` which fetches 1 message at a time). Amortizes Postgres transaction `fsync` overhead across 500 rows (3.6× faster than batch-100).

```python
# Step 2: Flush DLQ first
if bad and dlq.flush(30) > 0:
    raise RuntimeError("DLQ flush timed out; not committing offsets")

# Step 3: Commit Postgres batch transaction
if rows:
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany(INSERT_SQL, rows)
        inserted = cur.rowcount

# Step 4: Manually commit Kafka offsets synchronously
consumer.commit(asynchronous=False)
```
- **Strict Ordering (`DLQ flush → DB commit → Kafka offset commit`)**:
  1. If the process crashes during Step 2 or Step 3, Kafka offsets were never committed, so on restart the consumer re-reads the batch from the last committed offset (**zero data loss**).
  2. If the process crashes right *after* Step 3 (`conn.transaction()` committed) but *before* Step 4 (`consumer.commit()`), on restart the consumer re-reads the batch and re-runs `INSERT ... ON CONFLICT DO NOTHING`, resulting in **zero duplicate rows**.

## 4. Verified results (real runs, not estimates)

A burst of 100,000 simulated messages (`--count 100000 --rate 0 --seed 42`):

| Check | Expected | Actual |
|---|---|---|
| Simulator: valid / duplicate / malformed | — | 94,928 / 2,957 / 2,115 |
| `count(*)` = `count(DISTINCT event_id)` in `raw.events` | 94,928 | **94,928 = 94,928** |
| Messages in `campus.events.dlq` | 2,115 | **2,115** |
| Consumer reports `duplicates` | 2,957 | **2,957** |
| **Replay:** offsets rewound to 0, all 100k re-consumed | 0 new rows | **0 inserted, row count still 94,928** |

The replay is the important test. It simulates the worst case, a crash just before the offset commit, applied to the whole
topic. The table did not change.

Throughput and latency numbers: [benchmarks/results.md](../benchmarks/results.md).

## 5. Things I found by running it

1. **Partition skew.** With only 16 distinct keys hashed onto 6 partitions, partition 1 received **0** messages and partition 2
   received **34%** of all traffic (22,086 / 0 / 33,878 / 10,034 / 23,995 / 10,007). A 6-consumer group would have one
   idle consumer and one doing a third of the work. Possible fixes: higher-cardinality keys (such as `location+sensor_id`), more
   partitions than keys, or a random key when ordering doesn't matter (footfall counts are summed, so order is irrelevant there).
2. **Replays duplicate the DLQ.** The replay produced 2,115 more DLQ messages (4,230 in total). The DLQ is at-least-once
   as well. That is acceptable for a debugging queue; dedupe on `(source_partition, source_offset)` when reprocessing it.
3. **A fixed seed collided with the idempotent sink.** The simulator originally defaulted to `--seed 42`. Event IDs come from
   the seeded RNG, so every container restart would have re-sent the *same* IDs and the loader would silently drop them all as
   duplicates. The default is now a random seed, which is printed; `--seed` still gives reproducible benchmark runs.
4. **Burst latency is not real latency.** After a 100k burst, `ingested_at − kafka_ts` measures how long the backlog takes to
   drain (p50 around 21 s), not pipeline latency. Steady-state latency was measured separately (see results).

## 6. Simulated vs real: what I built and what I didn't

- **Simulated:** every event. Counts, ratings, and students (random 64-bit hashes) are all random. Messages carry a
  `simulated: true` header.
- **Built and tested by me:** the schema contract, the bad-data injection, the DLQ, the idempotent loader, the replay test, and the benchmarks.
- **Not done:** no real sensors, no multi-broker cluster (single-node Redpanda in `dev-container` mode, relaxed fsync), no
  Schema Registry, no auth/TLS.

## 7. Commands to verify

```powershell
docker compose up -d redpanda topics console postgres           # infra only
.\.venv\Scripts\pip install -r ingestion\requirements.txt
cd ingestion
..\.venv\Scripts\python -m pytest -q                              # 9 tests
..\.venv\Scripts\python -m campus_pipeline.simulator --count 100000 --rate 0 --seed 42
..\.venv\Scripts\python -m campus_pipeline.consumer --exit-when-idle 5
cd ..
docker compose exec -T postgres psql -U campus -d campus -c "SELECT count(*), count(DISTINCT event_id) FROM raw.events;"
docker compose exec -T redpanda rpk topic describe campus.events.dlq -p    # high-watermark = DLQ count
docker compose exec -T redpanda rpk topic describe campus.events -p        # per-partition counts (skew)
docker compose exec -T redpanda rpk group describe raw-loader              # consumer lag
# Replay / idempotency test:
docker compose exec -T redpanda rpk group seek raw-loader --to start --topics campus.events
# Read a DLQ message with its error header:
docker compose exec -T redpanda rpk topic consume campus.events.dlq -n 1
```

The Console UI at http://localhost:8080 shows topics, messages, headers, and consumer lag.

## 8. Interview Q&A (beginner → deep)

**Q: What is Kafka/Redpanda, in one line?**
A durable, append-only log split into partitions. Producers append to it; consumers read at their own pace and remember their
position (the offset).

**Q: What does "at-least-once" mean, and why did you choose it?**
Every message is processed one or more times, never zero. I commit the offset only after the DB write. A crash in between causes a
re-read, not a loss. I would rather handle duplicates than lose data.

**Q: Then how do you avoid duplicate rows?**
The sink is idempotent: `event_id` is the primary key and the insert is `ON CONFLICT DO NOTHING`. At-least-once delivery plus an
idempotent write gives effectively-once results. I proved it by rewinding offsets to 0 and replaying 100k messages: 0 rows were inserted.

**Q: Why not Kafka's exactly-once transactions?**
Kafka EOS covers Kafka→Kafka. My sink is Postgres, which is outside Kafka's transaction. To get exactly-once into Postgres you
either store offsets in the same DB transaction or make writes idempotent. Idempotent writes are simpler and also handle duplicates
sent by the *source*. My simulator injects 3% of those, and EOS would not catch them.

**Q: What does `enable.idempotence` on the producer do, then?**
The broker deduplicates retries of the same produce request (using producer ID + sequence number). That covers network-retry
duplicates only, not an application sending the same event twice.

**Q: What is a DLQ, and why use one?**
A dead-letter queue is a place to put messages that can't be processed, so a single bad record doesn't block the partition (a
"poison pill") and isn't silently dropped. Mine stores the original bytes plus headers: the error, the source partition, and the offset.

**Q: Why flush the DLQ *before* committing the DB transaction and offsets?**
If the offset were committed while the DLQ write was still in flight, a crash could lose the bad record entirely. The order is:
DLQ durable → DB durable → offset commit.

**Q: How did you choose the partition key, and what went wrong?**
Location / hostel / campus event, so each entity's events stay in order. With 16 keys on 6 partitions, the hash left one
partition empty and put 34% of traffic on another. In production I would use higher-cardinality keys, or a null key for
order-insensitive data like footfall counts.

**Q: What is consumer lag, and how do you monitor it?**
Lag = the log-end offset minus the committed offset, per partition: how far behind the consumer is. Check it with
`rpk group describe raw-loader` or the Console. Lag that keeps growing means consumers are slower than producers, so add
consumers (up to the partition count) or speed up the sink.

**Q: How would you scale the consumer?**
Run more instances with the same `group.id`, and Kafka spreads the partitions across them. The ceiling is the partition count
(6 here). The PK makes it safe for two consumers to see the same event during a rebalance. Beyond that, speed up the sink
(bigger batches, `COPY`).

**Q: What happens during a rebalance?**
Partitions are revoked and reassigned. Uncommitted messages from the revoked partitions get re-read by the new owner, which is
safe because of the idempotent insert. I call `consumer.close()` on shutdown so the group rebalances immediately instead of
waiting for the session timeout.

**Q: What is backpressure here?**
In the producer, if the broker is slower than the producer, librdkafka's local queue fills and `produce()` raises `BufferError`.
I then block on `poll()` until deliveries free up space, instead of crashing or using unbounded memory. In the consumer, it only
pulls the next batch after the current one is committed, so a slow Postgres naturally slows consumption (and shows up as lag).

**Q: How do you handle schema evolution?**
There is a `schema_version` field in the envelope. Adding optional fields is backward compatible (`extra="ignore"`). A breaking
change means `schema_version: 2` and a new model in the union, and the consumer accepts both during the migration. Unknown
versions go to the DLQ, so they can be replayed once the consumer is upgraded.

**Q: How would you backfill or reprocess?**
Raw is replayable: rewind the group (`rpk group seek ... --to start`, or to a timestamp) and re-consume. Idempotency makes it
safe. For DLQ records, fix the bug and then re-publish them to the main topic. Downstream daily backfills are Week 2 (Airflow).

**Q: Why are late events accepted but future events rejected?**
Late arrival is normal (offline devices, retries), and `event_ts` keeps the true event time, so aggregates bucket the event
correctly. A timestamp days in the future can only be a broken clock. A 5-minute allowance covers normal clock skew.

**Q: Where is the bottleneck?**
Measured in [benchmarks/results.md](../benchmarks/results.md): the producer reaches ~60k msg/s, the consumer ~3.9k msg/s
at batch 500 and ~6.9k msg/s at batch 2000. Validation alone runs at ~98k msg/s (25× faster than the consumer at batch 500),
so the bottleneck is the Postgres insert path — specifically, `fsync` on each `COMMIT`. Larger batches amortise that cost:
batch 2000 is 6.4× faster than batch 100. Steady-state latency at 200 msg/s: p50 725 ms, p95 1,214 ms.
