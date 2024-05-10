#!/usr/bin/env python3
"""
Stateful stream processor (Flink-style local runner).

Implements:
- event-time extraction + bounded out-of-orderness watermarks
- keyed tumbling windows (temperature / energy / vibration)
- rolling EWMA state per machine
- dynamic anomaly detection (threshold + statistical deviation)
- sinks metrics + alerts for InfluxDB / Grafana
"""

from __future__ import annotations

import json
import math
import os
import signal
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Deque, Dict, List, Optional, Tuple

from confluent_kafka import Consumer, Producer
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "sensors.raw")
ALERT_TOPIC = os.getenv("ALERT_TOPIC", "sensors.alerts")
METRICS_TOPIC = os.getenv("METRICS_TOPIC", "sensors.metrics")

WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "30"))
WATERMARK_LAG_SECONDS = int(os.getenv("WATERMARK_LAG_SECONDS", "5"))
TEMP_ABS_THRESHOLD = float(os.getenv("TEMP_ABS_THRESHOLD", "95"))
TEMP_ZSCORE = float(os.getenv("TEMP_ZSCORE", "2.5"))
ENERGY_SPIKE_RATIO = float(os.getenv("ENERGY_SPIKE_RATIO", "1.45"))

INFLUX_URL = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "iot-token-please-change")
INFLUX_ORG = os.getenv("INFLUX_ORG", "factory")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "sensors")

_running = True


def _stop(*_a):
    global _running
    _running = False


def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


@dataclass
class SensorEvent:
    machine_id: str
    line: str
    event_time: datetime
    temperature_c: float
    energy_kw: float
    vibration_mm_s: float
    event_id: str


@dataclass
class MachineState:
    ewma_temp: Optional[float] = None
    ewma_energy: Optional[float] = None
    recent_temps: Deque[float] = field(default_factory=lambda: deque(maxlen=60))
    recent_energy: Deque[float] = field(default_factory=lambda: deque(maxlen=60))
    last_alert_ts: float = 0.0


@dataclass
class WindowBuf:
    events: List[SensorEvent] = field(default_factory=list)
    max_event_time: Optional[datetime] = None


class EventTimeWindowProcessor:
    """Keyed tumbling windows with watermark-based triggering."""

    def __init__(self, window_size: int, watermark_lag: int):
        self.window_size = window_size
        self.watermark_lag = watermark_lag
        self.buffers: Dict[Tuple[str, int], WindowBuf] = defaultdict(WindowBuf)
        self.max_event_time: Optional[datetime] = None
        self.state: Dict[str, MachineState] = defaultdict(MachineState)

    def window_id(self, ts: datetime) -> int:
        return int(ts.timestamp()) // self.window_size

    def watermark(self) -> Optional[float]:
        if not self.max_event_time:
            return None
        return self.max_event_time.timestamp() - self.watermark_lag

    def add(self, event: SensorEvent) -> List[dict]:
        if self.max_event_time is None or event.event_time > self.max_event_time:
            self.max_event_time = event.event_time
        wid = self.window_id(event.event_time)
        key = (event.machine_id, wid)
        buf = self.buffers[key]
        buf.events.append(event)
        if buf.max_event_time is None or event.event_time > buf.max_event_time:
            buf.max_event_time = event.event_time
        return self._emit_ready()

    def _emit_ready(self) -> List[dict]:
        wm = self.watermark()
        if wm is None:
            return []
        ready = []
        to_delete = []
        for (machine_id, wid), buf in self.buffers.items():
            window_end = (wid + 1) * self.window_size
            if window_end <= wm and buf.events:
                ready.append(self._aggregate(machine_id, wid, buf.events))
                to_delete.append((machine_id, wid))
        for k in to_delete:
            del self.buffers[k]
        return ready

    def _aggregate(self, machine_id: str, wid: int, events: List[SensorEvent]) -> dict:
        temps = [e.temperature_c for e in events]
        energies = [e.energy_kw for e in events]
        vibs = [e.vibration_mm_s for e in events]
        line = events[0].line
        avg_temp = sum(temps) / len(temps)
        avg_energy = sum(energies) / len(energies)
        max_vib = max(vibs)
        st = self.state[machine_id]
        st.recent_temps.append(avg_temp)
        st.recent_energy.append(avg_energy)
        alpha = 0.3
        st.ewma_temp = avg_temp if st.ewma_temp is None else alpha * avg_temp + (1 - alpha) * st.ewma_temp
        st.ewma_energy = (
            avg_energy if st.ewma_energy is None else alpha * avg_energy + (1 - alpha) * st.ewma_energy
        )
        anomalies = self._detect(machine_id, st, avg_temp, avg_energy, max_vib)
        return {
            "machine_id": machine_id,
            "line": line,
            "window_start": datetime.fromtimestamp(wid * self.window_size, tz=timezone.utc).isoformat(),
            "window_end": datetime.fromtimestamp((wid + 1) * self.window_size, tz=timezone.utc).isoformat(),
            "event_count": len(events),
            "avg_temperature_c": round(avg_temp, 3),
            "avg_energy_kw": round(avg_energy, 3),
            "max_vibration_mm_s": round(max_vib, 3),
            "ewma_temperature_c": round(st.ewma_temp, 3),
            "ewma_energy_kw": round(st.ewma_energy, 3),
            "anomalies": anomalies,
        }

    def _detect(self, machine_id: str, st: MachineState, avg_temp: float, avg_energy: float, max_vib: float) -> List[str]:
        reasons = []
        if avg_temp >= TEMP_ABS_THRESHOLD:
            reasons.append("ABS_TEMP_THRESHOLD")
        if len(st.recent_temps) >= 8:
            mean = sum(st.recent_temps) / len(st.recent_temps)
            var = sum((x - mean) ** 2 for x in st.recent_temps) / len(st.recent_temps)
            std = math.sqrt(var) or 0.01
            if (avg_temp - mean) / std >= TEMP_ZSCORE:
                reasons.append("TEMP_ZSCORE")
        if st.ewma_energy and avg_energy >= st.ewma_energy * ENERGY_SPIKE_RATIO:
            reasons.append("ENERGY_SPIKE")
        if max_vib >= 2.5:
            reasons.append("HIGH_VIBRATION")
        # alert cooldown 60s
        now = time.time()
        if reasons and now - st.last_alert_ts < 60:
            return []
        if reasons:
            st.last_alert_ts = now
        return reasons


def to_influx_points(metric: dict) -> List[Point]:
    ts = datetime.fromisoformat(metric["window_end"])
    points = [
        Point("sensor_window_metrics")
        .tag("machine_id", metric["machine_id"])
        .tag("line", metric["line"])
        .field("avg_temperature_c", float(metric["avg_temperature_c"]))
        .field("avg_energy_kw", float(metric["avg_energy_kw"]))
        .field("max_vibration_mm_s", float(metric["max_vibration_mm_s"]))
        .field("ewma_temperature_c", float(metric["ewma_temperature_c"]))
        .field("ewma_energy_kw", float(metric["ewma_energy_kw"]))
        .field("event_count", int(metric["event_count"]))
        .time(ts, WritePrecision.NS)
    ]
    for reason in metric["anomalies"]:
        points.append(
            Point("sensor_alerts")
            .tag("machine_id", metric["machine_id"])
            .tag("line", metric["line"])
            .tag("reason", reason)
            .field("avg_temperature_c", float(metric["avg_temperature_c"]))
            .field("avg_energy_kw", float(metric["avg_energy_kw"]))
            .field("severity", 1)
            .time(ts, WritePrecision.NS)
        )
    return points


def main() -> None:
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": "iot-flink-style-processor",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        }
    )
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    consumer.subscribe([INPUT_TOPIC])

    influx = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
    write_api = influx.write_api(write_options=SYNCHRONOUS)
    proc = EventTimeWindowProcessor(WINDOW_SECONDS, WATERMARK_LAG_SECONDS)

    print(
        f"processor started input={INPUT_TOPIC} window={WINDOW_SECONDS}s "
        f"watermark_lag={WATERMARK_LAG_SECONDS}s influx={INFLUX_URL}"
    )

    while _running:
        msg = consumer.poll(0.5)
        if msg is None:
            continue
        if msg.error():
            print("kafka error:", msg.error())
            continue
        payload = json.loads(msg.value().decode("utf-8"))
        try:
            event = SensorEvent(
                machine_id=payload["machine_id"],
                line=payload.get("line", "UNK"),
                event_time=parse_ts(payload["sensor_ts"]),
                temperature_c=float(payload["temperature_c"]),
                energy_kw=float(payload["energy_kw"]),
                vibration_mm_s=float(payload["vibration_mm_s"]),
                event_id=payload.get("event_id", ""),
            )
        except Exception as exc:  # noqa: BLE001
            print("skip bad event:", exc)
            continue

        for metric in proc.add(event):
            producer.produce(METRICS_TOPIC, key=metric["machine_id"].encode(), value=json.dumps(metric).encode())
            if metric["anomalies"]:
                alert = {
                    "machine_id": metric["machine_id"],
                    "line": metric["line"],
                    "window_end": metric["window_end"],
                    "reasons": metric["anomalies"],
                    "avg_temperature_c": metric["avg_temperature_c"],
                    "avg_energy_kw": metric["avg_energy_kw"],
                }
                producer.produce(ALERT_TOPIC, key=metric["machine_id"].encode(), value=json.dumps(alert).encode())
                print("ALERT", alert)
            producer.poll(0)
            for point in to_influx_points(metric):
                write_api.write(bucket=INFLUX_BUCKET, record=point)

    consumer.close()
    producer.flush()
    influx.close()


if __name__ == "__main__":
    main()
