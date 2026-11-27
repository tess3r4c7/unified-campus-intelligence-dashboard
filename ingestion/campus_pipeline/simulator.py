"""SIMULATED campus event generator -> Redpanda.

Nothing produced here is real IIT Roorkee data. Place names are used only to
make the demo readable; every value (counts, ratings, students) is random.
Each message also carries a Kafka header `simulated: true`.

The generator deliberately injects bad data so the consumer has something to
handle:
  * duplicates  - an earlier valid message re-sent byte-for-byte (same event_id),
                  like a sensor retrying after a timeout
  * malformed   - broken JSON, missing fields, wrong types, out-of-range values,
                  unknown event types, naive or future timestamps
  * late events - valid, but event_ts is minutes to hours in the past

Two time modes:
  * live (default)  - event_ts = now. This is what a real sensor would send.
  * backfill        - --backfill-days N spreads event_ts over the last N days
                      using realistic time-of-day profiles (library busy in the
                      evening, mess feedback at meal times, ...). Optionally
                      --anomalies K plants K known anomalies (crowd surges and
                      stuck sensors) and writes them to --truth-file, so the ML
                      detector can be scored against ground truth.

Usage:
    python -m campus_pipeline.simulator --rate 50              # forever, 50 msg/s
    python -m campus_pipeline.simulator --count 200000 --rate 0  # benchmark burst
    python -m campus_pipeline.simulator --count 200000 --rate 0 --seed 42 \
        --backfill-days 14 --anomalies 12 --truth-file ../ml/ground_truth.json
"""
import argparse
import bisect
import itertools
import json
import random
import time
import uuid
from collections import Counter, deque
from datetime import datetime, timedelta, timezone
from typing import Iterator, Optional

from campus_pipeline import config

IST = timezone(timedelta(hours=5, minutes=30))

LOCATIONS = [
    "Central Library Main Gate",
    "Central Library Reading Hall",
    "Lecture Hall Complex",
    "Student Activity Centre",
    "Main Building",
    "Hobbies Club",
]
HOSTELS = [
    "Rajendra Bhawan",
    "Govind Bhawan",
    "Ravindra Bhawan",
    "Sarojini Bhawan",
    "Kasturba Bhawan",
    "Jawahar Bhawan",
]
# Each hostel gets a different average rating so later aggregates show a pattern.
HOSTEL_RATING_BIAS = {h: b for h, b in zip(HOSTELS, [0.6, 0.2, -0.3, 0.4, 0.0, -0.6])}
MEALS = ["breakfast", "lunch", "snacks", "dinner"]
CAMPUS_EVENTS = [
    ("MARS-WS-01", "MaRS Robotics Workshop"),
    ("MARS-TALK-02", "MaRS Talk: SLAM Basics"),
    ("COGNI-HACK-03", "Campus Hackathon"),
    ("CULT-NIGHT-04", "Cultural Night"),
]
COMMENTS = ["too oily", "great paneer", "cold food", "long queue", "good dal", None]

# kind -> share of valid traffic
KIND_WEIGHTS = {"footfall": 60, "mess_feedback": 25, "event_registration": 15}
MALFORMED_REASONS = [
    "not_json",
    "truncated_json",
    "missing_field",
    "wrong_type",
    "out_of_range",
    "unknown_event_type",
    "naive_timestamp",
    "future_timestamp",
]

# ---------------------------------------------------------------------------
# Backfill mode: time-of-day profiles (IST hours). Weight 0 = closed.
# These are invented but plausible; they exist so hourly charts and the
# anomaly detector have a real daily rhythm to learn, instead of flat noise.
# ---------------------------------------------------------------------------


def _hours(base: float, *peaks: tuple[int, int, float], open_: tuple[int, int] = (0, 24)) -> list[float]:
    """24 weights: `base` inside opening hours, overridden by (start, end, weight) peaks."""
    w = [base if open_[0] <= h < open_[1] else 0.0 for h in range(24)]
    for start, end, weight in peaks:
        for h in range(start, end):
            w[h] = weight
    return w


# location -> (weekday hourly weights, weekend multiplier)
LOCATION_PROFILES = {
    "Central Library Main Gate": (_hours(0.4, (10, 13, 0.9), (14, 18, 0.8), (20, 24, 1.0), open_=(8, 24)), 0.8),
    "Central Library Reading Hall": (_hours(0.3, (10, 13, 0.7), (14, 18, 0.7), (20, 24, 0.9), open_=(8, 24)), 0.9),
    "Lecture Hall Complex": (_hours(0.2, (8, 13, 1.0), (14, 18, 0.9), open_=(8, 19)), 0.15),
    "Student Activity Centre": (_hours(0.2, (17, 23, 0.9), open_=(9, 23)), 1.3),
    "Main Building": (_hours(0.3, (10, 13, 0.7), (14, 17, 0.6), open_=(9, 18)), 0.2),
    "Hobbies Club": (_hours(0.1, (18, 23, 0.8), open_=(14, 23)), 1.4),
}
MEAL_HOURS = {"breakfast": [7, 8], "lunch": [12, 13], "snacks": [16, 17], "dinner": [19, 20, 21]}
SURGE_MULTIPLIER = 3.5  # e.g. a weekend mid-sem exam in LHC or exam-week library rush


class BackfillProfile:
    """Samples historical event timestamps over the last `days` days.

    Footfall readings are drawn per (location, hour slot) with weight
    = time-of-day profile x weekend factor x anomaly multiplier, so a planted
    surge really does produce ~3.5x the readings in that hour (including quiet
    morning or weekend slots like a Saturday exam in LHC, where raw headcount is
    still lower than a weekday peak!). A planted "stuck_sensor" slot reports
    every reading as direction "in".
    """

    def __init__(self, days: int, anomalies: int, seed: int, now: datetime):
        self.end = now.replace(minute=0, second=0, microsecond=0)  # last complete hour
        self.start = self.end - timedelta(days=days)
        self.days = days

        slots, weights = [], []
        t = self.start
        while t < self.end:
            for loc, (profile, weekend) in LOCATION_PROFILES.items():
                w = profile[t.hour] * (weekend if t.weekday() >= 5 else 1.0)
                if w > 0:
                    slots.append((loc, t))
                    weights.append(w)
            t += timedelta(hours=1)

        # Plant anomalies with a separate RNG so the main stream is unaffected.
        # Half of surges are planted in off-peak/weekend hours (0.12 <= w < 0.45,
        # e.g. Saturday exam in LHC) and half in busy hours; stuck sensors require
        # active traffic (w >= 0.5).
        arng = random.Random(seed ^ 0xA5A5)
        n_total = min(anomalies, len(slots))
        n_surge = (2 * n_total + 2) // 3
        n_stuck = n_total - n_surge
        n_offpeak = n_surge // 2
        n_peak = n_surge - n_offpeak

        offpeak_pool = [i for i, w in enumerate(weights) if 0.12 <= w < 0.45]
        busy_pool = [i for i, w in enumerate(weights) if w >= 0.5]
        surge_slots = arng.sample(offpeak_pool, min(n_offpeak, len(offpeak_pool)))
        remaining_busy = [i for i in busy_pool if i not in set(surge_slots)]
        surge_slots += arng.sample(remaining_busy, min(n_peak, len(remaining_busy)))
        stuck_pool = [i for i in busy_pool if i not in set(surge_slots)]
        stuck_slots = arng.sample(stuck_pool, min(n_stuck, len(stuck_pool)))

        self.stuck: set[int] = set(stuck_slots)
        self.truth = []
        for i in surge_slots:
            weights[i] *= SURGE_MULTIPLIER
            loc, t = slots[i]
            self.truth.append({"location": loc, "date": t.date().isoformat(), "hour": t.hour, "type": "surge"})
        for i in stuck_slots:
            loc, t = slots[i]
            self.truth.append({"location": loc, "date": t.date().isoformat(), "hour": t.hour, "type": "stuck_sensor"})

        self.slots = slots
        self.cum = list(itertools.accumulate(weights))

    def footfall(self, rng: random.Random) -> tuple[str, datetime, bool]:
        i = bisect.bisect_left(self.cum, rng.random() * self.cum[-1])
        loc, t = self.slots[i]
        return loc, t + timedelta(seconds=rng.randrange(3600)), i in self.stuck

    def _ts(self, rng: random.Random, hour: int) -> datetime:
        day = self.start.date() + timedelta(days=rng.randrange(self.days + 1))
        ts = datetime(day.year, day.month, day.day, hour, tzinfo=IST) + timedelta(seconds=rng.randrange(3600))
        while ts >= self.end:  # keep everything in the past
            ts -= timedelta(days=1)
        while ts < self.start:
            ts += timedelta(days=1)
        return ts

    def mess(self, rng: random.Random, meal: str) -> datetime:
        return self._ts(rng, rng.choice(MEAL_HOURS[meal]))

    def registration(self, rng: random.Random) -> datetime:
        return self._ts(rng, rng.randint(9, 23))


def make_valid_event(
    rng: random.Random,
    students: list[str],
    now: datetime,
    late_rate: float,
    profile: Optional[BackfillProfile] = None,
) -> tuple[str, dict]:
    """Return (partition_key, envelope_dict) for one schema-valid event."""
    kind = rng.choices(list(KIND_WEIGHTS), weights=list(KIND_WEIGHTS.values()))[0]
    event_ts = None

    if kind == "footfall":
        stuck = False
        if profile:
            key, event_ts, stuck = profile.footfall(rng)
        else:
            key = rng.choice(LOCATIONS)
        direction = rng.choice(["in", "out"])
        payload = {"location": key, "direction": "in" if stuck else direction, "count": rng.randint(1, 25)}
    elif kind == "mess_feedback":
        key = rng.choice(HOSTELS)
        rating = round(rng.gauss(3.4 + HOSTEL_RATING_BIAS[key], 0.9))
        payload = {
            "hostel": key,
            "meal": rng.choice(MEALS),
            "rating": min(5, max(1, rating)),
            "comment": rng.choice(COMMENTS),
        }
        if profile:
            event_ts = profile.mess(rng, payload["meal"])
    else:
        event_id, event_name = rng.choice(CAMPUS_EVENTS)
        key = event_id
        payload = {
            "campus_event_id": event_id,
            "campus_event_name": event_name,
            "student_hash": rng.choice(students),
            "action": "cancel" if rng.random() < 0.1 else "register",
        }
        if profile:
            event_ts = profile.registration(rng)

    if event_ts is None:  # live mode
        event_ts = now
        if rng.random() < late_rate:
            event_ts = now - timedelta(minutes=rng.randint(10, 48 * 60))

    envelope = {
        # Derived from the seeded RNG so a run is reproducible with --seed.
        "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "event_type": kind,
        "schema_version": 1,
        "event_ts": event_ts.isoformat(),
        "source": "simulator",
        "payload": payload,
    }
    return key, envelope


def corrupt(rng: random.Random, envelope: dict, reason: str, now: datetime) -> bytes:
    """Turn a valid envelope into bytes that MUST fail validation."""
    env = json.loads(json.dumps(envelope))  # deep copy
    payload = env["payload"]
    numeric_field = {"footfall": "count", "mess_feedback": "rating"}.get(env["event_type"])

    if reason == "not_json":
        return b"\x00\xffsensor-garbage"
    if reason == "truncated_json":
        return json.dumps(env).encode()[:-7]
    if reason == "missing_field":
        del env[rng.choice(["event_id", "event_ts", "payload"])]
    elif reason == "wrong_type":
        if numeric_field:
            payload[numeric_field] = str(payload[numeric_field])  # "4" instead of 4
        else:
            payload["action"] = 1
    elif reason == "out_of_range":
        if numeric_field:
            payload[numeric_field] = rng.choice([0, -3, 999])
        else:
            payload["student_hash"] = "21114001"  # looks like a roll number -> rejected
    elif reason == "unknown_event_type":
        env["event_type"] = "parking"
    elif reason == "naive_timestamp":
        env["event_ts"] = now.replace(tzinfo=None).isoformat()
    elif reason == "future_timestamp":
        env["event_ts"] = (now + timedelta(days=2)).isoformat()
    else:
        raise ValueError(f"unknown reason {reason}")
    return json.dumps(env).encode()


def generate(
    seed: int = 42,
    duplicate_rate: float = 0.03,
    malformed_rate: float = 0.02,
    late_rate: float = 0.02,
    profile: Optional[BackfillProfile] = None,
) -> Iterator[tuple[str, str, bytes]]:
    """Endless stream of (label, key, value). label: valid | duplicate | malformed:<reason>."""
    rng = random.Random(seed)
    students = [f"{rng.getrandbits(64):016x}" for _ in range(2000)]
    recent: deque[tuple[str, bytes]] = deque(maxlen=1000)  # source for duplicates

    while True:
        now = datetime.now(IST)
        roll = rng.random()
        if roll < duplicate_rate and recent:
            key, value = rng.choice(recent)
            yield "duplicate", key, value
            continue

        key, envelope = make_valid_event(rng, students, now, late_rate, profile)
        if roll < duplicate_rate + malformed_rate:
            reason = rng.choice(MALFORMED_REASONS)
            yield f"malformed:{reason}", key, corrupt(rng, envelope, reason, now)
        else:
            value = json.dumps(envelope).encode()
            recent.append((key, value))
            yield "valid", key, value


def main() -> None:
    from confluent_kafka import Producer  # imported here so tests don't need librdkafka

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--count", type=int, default=0, help="messages to send (0 = forever)")
    parser.add_argument("--rate", type=float, default=50, help="messages/sec (0 = as fast as possible)")
    # Default: a fresh seed per run. A fixed default would make every container
    # restart re-send the same event_ids, which the sink would drop as duplicates.
    parser.add_argument("--seed", type=int, default=None, help="fix for a reproducible run")
    parser.add_argument("--duplicate-rate", type=float, default=0.03)
    parser.add_argument("--malformed-rate", type=float, default=0.02)
    parser.add_argument("--late-rate", type=float, default=0.02)
    parser.add_argument("--backfill-days", type=int, default=0, help="spread event_ts over the last N days (0 = live)")
    parser.add_argument("--anomalies", type=int, default=0, help="backfill only: plant K known footfall anomalies")
    parser.add_argument("--truth-file", default=None, help="backfill only: write planted anomalies to this JSON file")
    args = parser.parse_args()
    if args.seed is None:
        args.seed = random.SystemRandom().randrange(2**32)
    print(f"seed={args.seed}", flush=True)

    profile = None
    if args.backfill_days > 0:
        profile = BackfillProfile(args.backfill_days, args.anomalies, args.seed, datetime.now(IST))
        print(f"backfill {profile.start.isoformat()} -> {profile.end.isoformat()}, "
              f"{len(profile.truth)} planted anomalies", flush=True)
        if args.truth_file:
            with open(args.truth_file, "w", encoding="utf-8") as f:
                json.dump({"seed": args.seed, "simulated": True, "anomalies": profile.truth}, f, indent=2)

    producer = Producer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "acks": "all",  # wait for all in-sync replicas
            "enable.idempotence": True,  # broker drops producer-retry duplicates
            "linger.ms": 10,  # wait up to 10 ms to fill a batch
            "compression.type": "lz4",
        }
    )
    delivery_errors = Counter()

    def on_delivery(err, _msg):
        if err is not None:
            delivery_errors[str(err)] += 1

    counts: Counter[str] = Counter()
    reasons: Counter[str] = Counter()
    stream = generate(args.seed, args.duplicate_rate, args.malformed_rate, args.late_rate, profile)
    start = time.perf_counter()
    sent = 0
    try:
        for label, key, value in stream:
            if args.count and sent >= args.count:
                break
            while True:
                try:
                    producer.produce(
                        config.EVENTS_TOPIC,
                        key=key.encode(),
                        value=value,
                        headers=[("simulated", b"true")],
                        on_delivery=on_delivery,
                    )
                    break
                except BufferError:
                    # Local send queue is full: the broker is slower than us.
                    # Block until some deliveries complete (backpressure).
                    producer.poll(0.5)
            producer.poll(0)  # serve delivery callbacks
            sent += 1
            kind, _, reason = label.partition(":")
            counts[kind] += 1
            if reason:
                reasons[reason] += 1
            if args.rate:
                delay = start + sent / args.rate - time.perf_counter()
                if delay > 0:
                    time.sleep(delay)
            if sent % 10000 == 0:
                print(f"sent={sent} {dict(counts)}", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        remaining = producer.flush(30)
        elapsed = time.perf_counter() - start
        print(
            json.dumps(
                {
                    "seed": args.seed,
                    "sent": sent,
                    "by_label": dict(counts),
                    "malformed_reasons": dict(reasons),
                    "delivery_errors": dict(delivery_errors),
                    "undelivered_after_flush": remaining,
                    "elapsed_s": round(elapsed, 2),
                    "produce_rate_msgs_per_s": round(sent / elapsed, 1) if elapsed else None,
                },
                indent=2,
            ),
            flush=True,
        )


if __name__ == "__main__":
    main()
