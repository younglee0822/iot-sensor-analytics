#!/usr/bin/env python3
"""Synthetic factory IoT sensor producer → Kafka topic sensors.raw."""

from __future__ import annotations

import json
import math
import os
import random
import signal
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
TOPIC = os.getenv("TOPIC", "sensors.raw")
EVENTS_PER_SEC = float(os.getenv("EVENTS_PER_SEC", "40"))
LATE_EVENT_RATE = float(os.getenv("LATE_EVENT_RATE", "0.05"))

MACHINES = [
    {"machine_id": "PRESS-01", "line": "A", "base_temp": 68.0, "base_energy": 12.0, "base_vib": 0.8},
    {"machine_id": "PRESS-02", "line": "A", "base_temp": 70.0, "base_energy": 13.5, "base_vib": 0.9},
    {"machine_id": "CNC-01", "line": "B", "base_temp": 55.0, "base_energy": 8.0, "base_vib": 0.5},
    {"machine_id": "CNC-02", "line": "B", "base_temp": 57.0, "base_energy": 8.4, "base_vib": 0.55},
    {"machine_id": "OVEN-01", "line": "C", "base_temp": 145.0, "base_energy": 28.0, "base_vib": 0.3},
    {"machine_id": "OVEN-02", "line": "C", "base_temp": 148.0, "base_energy": 30.0, "base_vib": 0.35},
]

_running = True
# Inject overheating episodes
_anomaly_until: dict[str, float] = {}


def _stop(*_a):
    global _running
    _running = False


def maybe_start_anomaly(machine_id: str) -> None:
    if machine_id not in _anomaly_until and random.random() < 0.002:
        _anomaly_until[machine_id] = time.time() + random.uniform(20, 45)


def reading_for(machine: dict) -> dict:
    mid = machine["machine_id"]
    maybe_start_anomaly(mid)
    t = time.time()
    spike = mid in _anomaly_until and t < _anomaly_until[mid]
    if mid in _anomaly_until and t >= _anomaly_until[mid]:
        _anomaly_until.pop(mid, None)

    drift = math.sin(t / 40.0) * 1.5
    temp = machine["base_temp"] + drift + random.gauss(0, 0.6)
    energy = machine["base_energy"] + random.gauss(0, 0.35)
    vib = max(0.05, machine["base_vib"] + random.gauss(0, 0.05))

    if spike:
        temp += random.uniform(18, 35)
        energy *= random.uniform(1.4, 1.9)
        vib *= random.uniform(1.5, 2.2)

    event_time = datetime.now(timezone.utc)
    # Late / out-of-order events for watermark demos
    if random.random() < LATE_EVENT_RATE:
        event_time = datetime.fromtimestamp(event_time.timestamp() - random.uniform(3, 25), tz=timezone.utc)

    return {
        "event_id": str(uuid.uuid4()),
        "machine_id": mid,
        "line": machine["line"],
        "sensor_ts": event_time.isoformat(),
        "temperature_c": round(temp, 2),
        "energy_kw": round(energy, 3),
        "vibration_mm_s": round(vib, 3),
        "status": "ANOMALY_INJECTED" if spike else "OK",
    }


def main() -> None:
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 20, "compression.type": "lz4"})
    interval = 1.0 / max(EVENTS_PER_SEC, 1)
    print(f"producing to {TOPIC} via {BOOTSTRAP} at ~{EVENTS_PER_SEC}/s")
    while _running:
        machine = random.choice(MACHINES)
        event = reading_for(machine)
        producer.produce(TOPIC, key=event["machine_id"].encode(), value=json.dumps(event).encode())
        producer.poll(0)
        time.sleep(interval)
    producer.flush()


if __name__ == "__main__":
    main()
