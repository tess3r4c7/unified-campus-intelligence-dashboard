"""Offline: how fast is decode + pydantic validation alone (no Kafka, no DB)?"""
import json
import time
from itertools import islice

from campus_pipeline.simulator import generate
from campus_pipeline.schemas import validate_event

msgs = [v for _, _, v in islice(generate(seed=42), 100_000)]
start = time.perf_counter()
ok = bad = 0
for v in msgs:
    try:
        validate_event(json.loads(v))
        ok += 1
    except ValueError:
        bad += 1
elapsed = time.perf_counter() - start
print(json.dumps({"messages": len(msgs), "ok": ok, "bad": bad, "elapsed_s": round(elapsed, 2),
                  "validate_msgs_per_s": round(len(msgs) / elapsed)}))
