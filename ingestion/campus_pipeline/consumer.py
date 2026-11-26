"""Kafka -> Postgres raw loader with validation, dedup and a dead-letter queue.

Loop, per batch of up to --batch-size messages:
  1. decode + validate each message (pydantic, schemas.py)
  2. invalid -> produce to the DLQ topic with the reason in headers, then flush
  3. valid   -> INSERT ... ON CONFLICT (event_id) DO NOTHING, one transaction
  4. commit Kafka offsets ONLY after steps 2 and 3 succeeded

If we crash between 3 and 4, the batch is re-read on restart (at-least-once).
The primary key turns those re-reads into no-ops, so Postgres ends up with each
event exactly once ("effectively once").

Usage:
    python -m campus_pipeline.consumer                    # run forever
    python -m campus_pipeline.consumer --exit-when-idle 10  # benchmark mode
"""
import argparse
import json
import signal
import time
from datetime import datetime, timezone

import psycopg
from confluent_kafka import TIMESTAMP_NOT_AVAILABLE, Consumer, KafkaException, Producer
from psycopg.types.json import Jsonb

from campus_pipeline import config
from campus_pipeline.schemas import validate_event

INSERT_SQL = """
INSERT INTO raw.events (
    event_id, event_type, schema_version, event_ts, source, payload,
    kafka_topic, kafka_partition, kafka_offset, kafka_ts
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""


def to_row(msg) -> tuple:
    """Validate one Kafka message and map it to a raw.events row. Raises ValueError."""
    if msg.value() is None:
        raise ValueError("empty message value")
    obj = json.loads(msg.value())  # JSONDecodeError / UnicodeDecodeError are ValueErrors
    event = validate_event(obj)  # pydantic.ValidationError is a ValueError too

    ts_type, ts_ms = msg.timestamp()
    kafka_ts = None
    if ts_type != TIMESTAMP_NOT_AVAILABLE:
        kafka_ts = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)

    return (
        event.event_id,
        event.event_type,
        event.schema_version,
        event.event_ts,
        event.source,
        Jsonb(obj["payload"]),  # store what the producer sent, unchanged
        msg.topic(),
        msg.partition(),
        msg.offset(),
        kafka_ts,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--exit-when-idle", type=float, default=0, help="exit after N idle seconds (0 = never)")
    args = parser.parse_args()

    consumer = Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "group.id": config.CONSUMER_GROUP,
            "enable.auto.commit": False,  # we commit manually, after the DB write
            "auto.offset.reset": "earliest",  # new group starts from the beginning
        }
    )
    dlq = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "acks": "all", "enable.idempotence": True})
    dlq_errors: list[str] = []

    def on_dlq_delivery(err, _msg):
        if err is not None:
            dlq_errors.append(str(err))

    stop = False

    def request_stop(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    stats = {"consumed": 0, "inserted": 0, "duplicates": 0, "dead_lettered": 0}
    first_msg_at = last_msg_at = None
    last_report = time.perf_counter()
    last_report_consumed = 0

    consumer.subscribe([config.EVENTS_TOPIC])
    print(f"consuming {config.EVENTS_TOPIC} as group '{config.CONSUMER_GROUP}'", flush=True)

    try:
        with psycopg.connect(config.POSTGRES_DSN) as conn:
            while not stop:
                msgs = consumer.consume(num_messages=args.batch_size, timeout=1.0)
                now = time.perf_counter()

                if not msgs:
                    if args.exit_when_idle and last_msg_at and now - last_msg_at > args.exit_when_idle:
                        break
                    continue

                rows, bad = [], []
                for msg in msgs:
                    if msg.error():
                        # Broker/partition-level error, not a bad record.
                        raise KafkaException(msg.error())
                    try:
                        rows.append(to_row(msg))
                    except ValueError as exc:
                        bad.append((msg, f"{type(exc).__name__}: {exc}"[:500]))

                # 2. dead-letter invalid records, keep original bytes for replay/debugging
                for msg, reason in bad:
                    dlq.produce(
                        config.DLQ_TOPIC,
                        key=msg.key(),
                        value=msg.value(),
                        headers=[
                            ("error", reason.encode()),
                            ("source_topic", msg.topic().encode()),
                            ("source_partition", str(msg.partition()).encode()),
                            ("source_offset", str(msg.offset()).encode()),
                        ],
                        on_delivery=on_dlq_delivery,
                    )
                if bad and dlq.flush(30) > 0:
                    raise RuntimeError("DLQ flush timed out; not committing offsets")
                if dlq_errors:
                    raise RuntimeError(f"DLQ delivery failed: {dlq_errors[:3]}")

                # 3. idempotent insert, one transaction per batch
                inserted = 0
                if rows:
                    with conn.transaction(), conn.cursor() as cur:
                        cur.executemany(INSERT_SQL, rows)
                        inserted = cur.rowcount  # rows actually inserted (conflicts excluded)

                # 4. only now is it safe to move the consumer group forward
                consumer.commit(asynchronous=False)

                stats["consumed"] += len(msgs)
                stats["inserted"] += inserted
                stats["duplicates"] += len(rows) - inserted
                stats["dead_lettered"] += len(bad)
                first_msg_at = first_msg_at or now
                last_msg_at = time.perf_counter()

                if last_msg_at - last_report >= 5:
                    rate = (stats["consumed"] - last_report_consumed) / (last_msg_at - last_report)
                    print(f"{stats} rate={rate:.0f} msg/s", flush=True)
                    last_report, last_report_consumed = last_msg_at, stats["consumed"]
    finally:
        consumer.close()  # leave the group cleanly so partitions are reassigned fast
        busy = (last_msg_at - first_msg_at) if first_msg_at else 0
        summary = {
            **stats,
            "busy_s": round(busy, 2),
            "throughput_msgs_per_s": round(stats["consumed"] / busy, 1) if busy else None,
            "batch_size": args.batch_size,
        }
        print(json.dumps(summary, indent=2), flush=True)


if __name__ == "__main__":
    main()
