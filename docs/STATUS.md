# Build status — 18 November 2026

Implemented: source acquisition/provenance, configurable producer and labelled
fault injection, raw audit/rejection reasons, watermarked deduplication, immutable
accepted Parquet, sliding-window aggregation, deterministic Cassandra writes,
three bounded query functions, batch reference/comparison, measured progress/
latency reports, course-derived cluster configuration and CI.

## Verified on the 8 GiB ARM Mac

- Eight basic tests, including partial-download rejection and cleanup after startup failure.
- Two real Spark component tests in one 2 GiB container: known arithmetic,
  quality, deduplication, checkpoint restart, late drop and batch equality.
- Real Kafka -> clustered Spark -> HDFS -> Cassandra integration in a reduced
  development topology: 3 Kafka brokers, 3 DataNodes, 1 active worker and 1 active
  Cassandra node (RF=2, consistency ONE; second replica paused after setup).
- Two synthetic six-delivery replays: 12 deliveries, 7 duplicates removed,
  5 accepted measurements, 9 stored windows. Three real Cassandra queries pass:
  known whole-window mean 2 kW; one partial-window alert under the stated rule.
- Same-input Spark reference versus Cassandra: 9 expected, 9 stored, 0 mismatches.
- Ordinary restart using the existing HDFS checkpoints exits successfully and
  retains those result counts. This is not a mid-write crash demonstration.
- All full-topology services reached idle readiness; both Spark workers registered
  and both Cassandra nodes were healthy. Computation with all active caused OOM
  exits, so this is not a passed full-topology run.
- Engine image build, both Compose profiles and initial GitHub CI passed.

Retained compact evidence: [Mac synthetic check](evidence/mac-smoke-2026-11-18.json).
Generated detailed reports remain in ignored `reports/smoke-mac/` and HDFS.

## Pending

The official UCI download repeatedly timed out/returned incomplete transfers on
this connection. No original observations were substituted or invented. The
bounded downloader rejects partial archives; retry acquisition on a working
connection before source preparation and real replays.

Still required: real-source preparation/calibration, 10k/200k replay, final full
2-worker/2-active-Cassandra processing, live failure demonstrations, NoSQL
before/after and one-vs-two-worker benchmarks, and >=100 observations for p95.
The professor specifies a 16 GB host for that subject's final cluster. We continue
Mac development with a clearly labelled reduced profile; no full workload,
exactly-once or performance guarantee is claimed.

The presentation platform, final report, slides and backup video are later work.
