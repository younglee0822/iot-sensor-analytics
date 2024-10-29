# Assumptions & trade-offs

## Assumptions
- Six factory machines across three lines are representative enough for anomaly demos.
- 30-second tumbling windows balance alert latency vs noise.
- Absolute temperature threshold of 95°C is a plant-configurable guardrail.

## Trade-offs
- Python stateful runner prioritizes demo reliability over Flink cluster ops complexity; Flink SQL is provided for parity.
- Statistical z-score uses recent window averages, not a full seasonal baseline model.
- Alert cooldown (60s) may delay repeated true positives during prolonged failures — tunable via code/env.
