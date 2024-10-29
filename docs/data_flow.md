# Data flow

1. Producer emits multi-machine readings to `sensors.raw` (includes late events).
2. Processor assigns event-time, maintains per-machine state, closes 30s windows when watermark passes.
3. Window metrics land in InfluxDB + `sensors.metrics`.
4. Anomalies publish to `sensors.alerts` with cooldown.
5. Grafana visualizes temps/energy/vibration and alert volume.
