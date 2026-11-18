# Build status — 18 November 2026

This file distinguishes implemented code from measured acceptance evidence.

Implemented: acquisition/provenance, configurable producer and labelled fault
injection, raw audit with rejection reasons, watermarked deduplication, immutable
accepted Parquet publication, sliding window aggregation, deterministic Cassandra
writes, three bounded query functions, batch reference/comparison, progress and
latency summaries, course-derived cluster configuration and a basic CI workflow.

Verified on the 8 GB ARM development Mac:

- Six basic tests: event identity, controlled duplicates/delays/spikes, run contract,
  nearest-rank p95 and the 100-observation minimum.
- Two actual Spark component checks in a single 2 GB container: parsing/quality,
  known averages/alerts, stateful duplicates, restart from checkpoint, late drop,
  same-input batch equality and incompatible-run rejection.
- Docker engine image build including matching Spark–Kafka connector.
- Compose structure accepted by `docker compose config --quiet`.

Pending: full 3-broker Kafka + 2-worker Spark + HDFS + 2-node Cassandra run,
real Cassandra queries, live fault demonstrations, 10k/200k end-to-end replay,
NoSQL before/after and one-vs-two-worker benchmarks, full performance report and
final threshold calibration. These require the course's >=16 GB host. No full
end-to-end exactly-once or performance claim is made.

The presentation platform, final report, slides and backup video are later work.
