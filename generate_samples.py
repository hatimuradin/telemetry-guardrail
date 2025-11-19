#!/usr/bin/env python3
# generate_samples.py
# Creates samples/healthy_batch.json and samples/spike_batch.json (1000 events each).

import json
import os
import random
import uuid
from datetime import datetime, timedelta

random.seed(42)

OUT_DIR = "samples"
NUM_EVENTS = 1000
NUM_SPIKE_EVENTS = 30

SERVICES = ["orders-api", "checkout-api", "billing-api"]
REGIONS = ["us-east-1", "eu-central-1"]
VERSIONS = ["v41", "v42", "v43"]

START_TS = datetime.fromisoformat("2025-01-01T12:00:00+00:00")

def make_event(service, ts, p95, err, rps, region, version):
    return {
        "event_id": str(uuid.uuid4()),
        "service_id": service,
        "ts": ts.isoformat(),
        "metrics": {
            "p95_ms": round(p95, 2),
            "err_rate": round(err, 5),
            "rps": int(rps)
        },
        "tags": {
            "region": region,
            "version": version
        }
    }

def generate_healthy():
    events = []
    for i in range(NUM_EVENTS):
        svc = SERVICES[i % len(SERVICES)]
        region = random.choice(REGIONS)
        version = random.choice(VERSIONS)

        # timestamps spaced by seconds over ~15 minutes
        ts = START_TS + timedelta(seconds=i * 1)  # simple pacing

        # healthy metrics
        p95 = random.uniform(100, 220)          # ms
        err = random.uniform(0.0, 0.02)         # 0% - 2%
        rps = random.uniform(200, 400)

        events.append(make_event(svc, ts, p95, err, rps, region, version))
    return events

def generate_spike():
    events = []
    for i in range(NUM_SPIKE_EVENTS):
        svc = SERVICES[i % len(SERVICES)]
        region = random.choice(REGIONS)
        version = random.choice(VERSIONS)
        ts = START_TS + timedelta(seconds=i * 1)


        # anomalous region: high latency and error rate
       
        # p95 = random.uniform(600, 900) if random.random() < 0.85 else random.uniform(200, 400)
        # err = random.uniform(0.06, 0.20) if random.random() < 0.85 else random.uniform(0.0, 0.04)

        p95 = random.uniform(600, 900)
        err = random.uniform(0.06, 0.20)

        rps = random.uniform(300, 500)
        events.append(make_event(svc, ts, p95, err, rps, region, version))
    
    return events

def save(fname, arr):
    os.makedirs(OUT_DIR, exist_ok=True)
    path = os.path.join(OUT_DIR, fname)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(arr, f, indent=2)
    print(f"wrote {path} ({len(arr)} events)")

def main():
    healthy = generate_healthy()
    spike = generate_spike()
    save("healthy_batch.json", healthy)
    save("spike_batch.json", spike)

if __name__ == "__main__":
    main()
