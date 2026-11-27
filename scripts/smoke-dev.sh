#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
dc() { docker compose -f compose.yaml -f compose.dev.yaml "$@"; }
smoke_run="smoke-$(date -u +%Y%m%d%H%M%S)"
app() {
    dc exec -T -e ENERGY_RUN_ID="$smoke_run" -e ENERGY_TOPIC="energy-$smoke_run" \
        -e ENERGY_CASSANDRA_HOSTS=cassandra1 -e ENERGY_WINDOW_MINUTES=5 \
        -e ENERGY_SLIDE_MINUTES=1 -e ENERGY_WATERMARK_MINUTES=10 \
        -e ENERGY_THRESHOLD_KW=2.5 -e ENERGY_MIN_SAMPLES=3 -e ENERGY_PARTITIONS=4 jupyter "$@"
}
printf '%s\n' "Synthetic development check: $smoke_run"
app python -m energy_streaming.cli init-topic
app python -m energy_streaming.cli replay --file /workspace/tests/fixtures/household_small.txt --count 5 --rate 5 --duplicate-every 5
app spark-submit /workspace/jobs/stream.py --drain-and-exit
app spark-submit /workspace/jobs/validate.py
app python /workspace/jobs/check_fixture.py
printf '%s\n' "Evidence: reports/$smoke_run/" 'Use make stop-dev to release RAM; volumes and reports are retained.'
