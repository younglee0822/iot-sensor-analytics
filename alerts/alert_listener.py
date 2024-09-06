#!/usr/bin/env python3
"""Simple alert consumer — prints / optionally forwards SNS-style notifications."""

from __future__ import annotations

import json
import os
import signal

from confluent_kafka import Consumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
TOPIC = os.getenv("ALERT_TOPIC", "sensors.alerts")
_running = True


def _stop(*_a):
    global _running
    _running = False


def main() -> None:
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    c = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": "iot-alert-printer",
            "auto.offset.reset": "latest",
        }
    )
    c.subscribe([TOPIC])
    print(f"listening for alerts on {TOPIC}")
    while _running:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        alert = json.loads(msg.value().decode())
        print(
            f"[ALERT] machine={alert['machine_id']} line={alert['line']} "
            f"reasons={alert['reasons']} temp={alert['avg_temperature_c']} "
            f"energy={alert['avg_energy_kw']}"
        )
    c.close()


if __name__ == "__main__":
    main()
