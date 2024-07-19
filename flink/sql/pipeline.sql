-- Flink SQL equivalent of the stateful sensor analytics job
-- Deploy with Flink SQL Client + Kafka connector jars

CREATE TABLE sensors_raw (
  event_id STRING,
  machine_id STRING,
  line STRING,
  sensor_ts TIMESTAMP(3),
  temperature_c DOUBLE,
  energy_kw DOUBLE,
  vibration_mm_s DOUBLE,
  status STRING,
  WATERMARK FOR sensor_ts AS sensor_ts - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'sensors.raw',
  'properties.bootstrap.servers' = 'kafka:9092',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601'
);

CREATE TABLE sensor_window_metrics (
  machine_id STRING,
  line STRING,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  event_count BIGINT,
  avg_temperature_c DOUBLE,
  avg_energy_kw DOUBLE,
  max_vibration_mm_s DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = 'sensors.metrics',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

INSERT INTO sensor_window_metrics
SELECT
  machine_id,
  line,
  window_start,
  window_end,
  COUNT(*) AS event_count,
  AVG(temperature_c) AS avg_temperature_c,
  AVG(energy_kw) AS avg_energy_kw,
  MAX(vibration_mm_s) AS max_vibration_mm_s
FROM TABLE(
  TUMBLE(TABLE sensors_raw, DESCRIPTOR(sensor_ts), INTERVAL '30' SECOND)
)
GROUP BY machine_id, line, window_start, window_end;

-- Anomaly view example (absolute temperature threshold)
CREATE VIEW overheating AS
SELECT *
FROM sensor_window_metrics
WHERE avg_temperature_c >= 95.0;
