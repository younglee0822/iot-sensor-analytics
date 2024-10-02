#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
echo "Starting IoT sensor analytics stack..."
docker compose up -d --build
echo
echo "Grafana : http://localhost:3000  (admin / admin)"
echo "Flink   : http://localhost:8081"
echo "Influx  : http://localhost:8086"
echo
docker compose ps
