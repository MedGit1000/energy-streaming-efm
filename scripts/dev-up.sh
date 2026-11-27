#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
dc() { docker compose -f compose.yaml -f compose.dev.yaml "$@"; }
printf '%s\n' 'Development only: staged setup, then one active worker/replica.'
# Release compute memory while setting up both Cassandra replicas.
dc stop spark-worker1 spark-worker2 cassandra2 kafka1 kafka2 kafka3
dc up -d --wait --wait-timeout 240 namenode datanode1 datanode2 datanode3 jupyter cassandra1 cassandra2
dc exec -T jupyter python -c 'from energy_streaming.cassandra_io import initialise; from energy_streaming.config import Settings; initialise(Settings.from_env()); print("Cassandra RF=2 schema ready")'
dc stop cassandra2
dc up -d --wait --wait-timeout 120 spark-worker1 kafka1 kafka2 kafka3
kafka_ready=0
for attempt in {1..30}; do
    if dc exec -T jupyter python -m energy_streaming.cli init-topic >/dev/null 2>&1; then
        kafka_ready=1
        break
    fi
    printf '%s\n' "Waiting for Kafka metadata ($attempt/30)..."
    sleep 2
done
if [[ "$kafka_ready" != 1 ]]; then
    printf '%s\n' 'Kafka topic setup failed; inspect the actual error:' >&2
    dc exec -T jupyter python -m energy_streaming.cli init-topic
    exit 1
fi
printf '%s\n' 'Development ready: second worker and Cassandra replica intentionally paused.'
printf '%s\n' 'Full course topology remains in compose.yaml; this is not its acceptance run.'
