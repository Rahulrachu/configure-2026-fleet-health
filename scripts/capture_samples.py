#!/usr/bin/env python3
"""Tap the three live topics for N seconds and write samples/*.jsonl (real pipeline output)."""
import json
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from fleethealth import config  # noqa: E402
from fleethealth.kafka_io import make_consumer  # noqa: E402

secs = float(sys.argv[1]) if len(sys.argv) > 1 else 200
c = make_consumer(f"fleet-health-samples-{uuid.uuid4().hex[:6]}", list(config.ALL_TOPICS), "latest")
out = {t: open(ROOT / "samples" / f"{t}.jsonl", "w") for t in config.ALL_TOPICS}
counts = {t: 0 for t in config.ALL_TOPICS}
end = time.time() + secs
while time.time() < end:
    m = c.poll(0.5)
    if m is None or m.error():
        continue
    out[m.topic()].write(m.value().decode() + "\n")
    counts[m.topic()] += 1
c.close()
for f in out.values():
    f.close()
print(counts)
