"""Unit tests: no Kafka or Postgres needed.

The key property: everything the simulator labels `malformed` must be rejected
by the schema, and everything labelled `valid`/`duplicate` must be accepted.
If these drift apart, the consumer's counts can no longer be checked against
the simulator's ground truth.
"""
import itertools
import json
from collections import Counter
from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from campus_pipeline.schemas import validate_event
from campus_pipeline.simulator import generate


def parse(value: bytes):
    return validate_event(json.loads(value))


def test_simulator_labels_match_validator():
    labels = Counter()
    for label, _key, value in itertools.islice(generate(seed=7, malformed_rate=0.2), 5000):
        kind = label.split(":")[0]
        labels[kind] += 1
        if kind == "malformed":
            with pytest.raises(ValueError):  # JSONDecodeError and ValidationError
                parse(value)
        else:
            parse(value)
    assert labels["malformed"] > 0 and labels["duplicate"] > 0


def test_duplicates_reuse_event_id():
    seen = set()
    for label, _key, value in itertools.islice(generate(seed=1, duplicate_rate=0.3), 2000):
        if label.startswith("malformed"):
            continue
        event_id = json.loads(value)["event_id"]
        if label == "duplicate":
            assert event_id in seen
        else:
            assert event_id not in seen
            seen.add(event_id)


def test_same_seed_is_reproducible():
    # event_ts uses the wall clock, so compare labels, keys and event_ids instead of raw bytes.
    def fingerprint(seed):
        out = []
        for label, key, value in itertools.islice(generate(seed=seed), 500):
            event_id = None if label.startswith("malformed") else json.loads(value)["event_id"]
            out.append((label, key, event_id))
        return out

    assert fingerprint(3) == fingerprint(3)
    assert fingerprint(3) != fingerprint(4)


def _event(**overrides):
    base = {
        "event_id": "6f1c1f9e-7a63-4c55-9d2b-0f4c6c1d2a10",
        "event_type": "mess_feedback",
        "schema_version": 1,
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "source": "test",
        "payload": {"hostel": "Govind Bhawan", "meal": "lunch", "rating": 4},
    }
    base.update(overrides)
    return base


def test_unknown_extra_fields_are_ignored():
    event = validate_event(_event(new_field="x", payload={"hostel": "G", "meal": "lunch", "rating": 4, "spice": 2}))
    assert event.payload.rating == 4


@pytest.mark.parametrize(
    "overrides",
    [
        {"payload": {"hostel": "G", "meal": "lunch", "rating": "4"}},
        {"payload": {"hostel": "G", "meal": "brunch", "rating": 4}},
        {"schema_version": 2},
        {"event_ts": "2026-10-20T10:00:00"},
        {"event_ts": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()},
    ],
)
def test_rejects_bad_events(overrides):
    with pytest.raises(ValidationError):
        validate_event(_event(**overrides))
