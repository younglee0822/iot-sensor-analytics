# Changelog

- 2024-02-02: chore: scaffold iot sensor analytics repository
- 2024-03-27: feat(kafka): add docker compose skeleton with kafka
- 2024-03-29: feat(producer): emit synthetic factory sensor readings
- 2024-04-16: feat(producer): inject late events and overheating episodes
- 2024-05-10: feat(flink): add event-time window processor skeleton
- 2024-05-31: feat(flink): implement watermarks and tumbling aggregates
- 2024-06-07: feat(flink): add ewma state and anomaly detection rules
- 2024-06-28: feat(flink): sink window metrics and alerts to influxdb
- 2024-07-19: feat(sql): add flink sql pipeline equivalent
- 2024-07-22: feat(influx): wire influxdb service into compose stack
- 2024-08-02: feat(grafana): provision datasource and iot dashboard
- 2024-09-06: feat(alerts): add kafka alert listener utility
- 2024-09-13: feat(infra): terraform kinesis sns and cloudwatch alarm
- 2024-10-02: chore: add start and stop scripts
- 2024-10-29: docs: write architecture readme and data flow
- 2024-11-04: refactor(processor): add alert cooldown to cut noise
- 2024-11-13: chore: expose flink ui and external kafka listener
- 2025-01-08: docs: document assumptions and aws mapping
