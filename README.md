# Real-Time IoT Sensor Analytics

Stateful streaming pipeline for factory-floor sensors: detect overheating and abnormal energy use before equipment fails.

## Architecture

```text
IoT / Synthetic Sensors
          │
          ▼
     Kafka (sensors.raw)
          │
          ▼
 Flink-style stateful processor
  • event-time + watermarks
  • 30s tumbling windows
  • EWMA rolling state
  • anomaly rules / z-score
          │
    ┌─────┴──────┐
    ▼            ▼
sensors.metrics  sensors.alerts
    │            │
    └─────┬──────┘
          ▼
       InfluxDB ──► Grafana dashboards
          │
          └── alert listener / SNS (AWS mapping)
```

| Layer | Local / OSS | AWS mapping |
|---|---|---|
| Ingestion | Kafka | Kinesis |
| Processing | Flink SQL + stateful runner | Managed Flink |
| Storage | InfluxDB | Timestream |
| Alerting | Grafana + Kafka alerts | CloudWatch / SNS |

## Key features

- **Event-time + watermarks** for late/out-of-order readings (~5% late events injected)
- **Stateful rolling computations** (EWMA + window averages)
- **Dynamic anomaly detection** (absolute temp, z-score, energy spike, vibration)
- **High-throughput Kafka** ingestion with synthetic multi-machine load
- **Alert cooldown** to reduce false-positive chatter

## Quick start

```bash
chmod +x scripts/*.sh
./scripts/start.sh
```

| UI | URL |
|---|---|
| Grafana | http://localhost:3000 (`admin` / `admin`) |
| Flink JM | http://localhost:8081 |
| InfluxDB | http://localhost:8086 |

Optional alert tail:

```bash
pip install confluent-kafka
KAFKA_BOOTSTRAP=localhost:9094 python alerts/alert_listener.py
```

Stop:

```bash
./scripts/stop.sh
```

## Assumptions & trade-offs

- Local runner implements Flink window/watermark semantics in Python for easy demo; `flink/sql/pipeline.sql` is the Flink-native equivalent for cluster submit.
- Thresholds are config-driven env vars, not a trained ML model (keeps ops simple and explainable).
- InfluxDB retained for ops dashboards; warehouse export can be added later for long-term analytics.

## Project layout

```text
producer/           synthetic sensor generator
flink/jobs/         stateful stream processor
flink/sql/          Flink SQL DDL/DML
alerts/             alert consumer
grafana/            provisioned IoT dashboard
infra/terraform/    AWS Kinesis/SNS/CloudWatch sketch
```
## Screenshot
<img width="1912" height="947" alt="Screenshot 2026-08-01 at 9 25 01 PM" src="https://github.com/user-attachments/assets/d90e592e-811a-40cc-b4e9-3458b39473f1" />
<img width="1911" height="952" alt="Screenshot 2026-08-01 at 9 23 09 PM" src="https://github.com/user-attachments/assets/4aa0a71e-499b-442e-bc7a-578bc314f6ad" />
<img width="1604" height="639" alt="Screenshot 2026-08-01 at 9 22 19 PM" src="https://github.com/user-attachments/assets/7fb8999a-4525-4207-b58b-750971a5e0c5" />
