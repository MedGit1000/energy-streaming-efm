# Build status — 25 November 2026

Implemented: source acquisition/provenance, configurable producer and labelled
fault injection, raw audit/rejection reasons, watermarked deduplication, immutable
accepted Parquet, sliding-window aggregation, deterministic Cassandra writes,
three bounded query functions, batch reference/comparison, measured progress/
latency reports, course-derived cluster configuration and CI.

## Verified in development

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
- Both Spark workers registered and both Cassandra nodes reached health during
  the startup check. The full-topology workload results are pending.
- Engine image build, both Compose profiles and initial GitHub CI passed.

Retained compact evidence: [Mac synthetic check](evidence/mac-smoke-2026-11-18.json).
Generated detailed reports remain in ignored `reports/smoke-mac/` and HDFS.

## Real-data development replay

The local UCI file's SHA-256 matches `data/manifests/uci.json` and the replay plans.
HDFS reported all eight blocks of the uploaded file healthy with two live replicas
per block across three DataNodes.
The first 200-reading run (`real-slow-20261124223513`) accepted all 200 readings
but differed from batch in 9 of 204 windows. The window stage recorded nine
watermark drops. Kafka messages now use sensor ID as their key and retain event
ID for deduplication.

Two isolated reruns at 10 readings per second accepted all 200 readings and
matched all 204 windows. The multi-batch rerun capped Spark at 50 Kafka offsets
per trigger and recorded zero watermark drops in acceptance and aggregation.
See `reports/real-sensor-key-20261124225641/` and
`reports/real-sensor-batches-20261124225831/`. The first rerun also saved a
Cassandra snapshot that the dashboard report loader read successfully.

The 10,000-reading run (`real-sensor-10k-20261124230048`) accepted 9,998
readings and rejected two missing active-power values. All 10,004 Cassandra
windows matched the batch reference, and the stateful stages reported zero
watermark drops. The run resumed from its HDFS checkpoints. The batch comparator
reuses a single Cassandra read. The controlled fault tests are tracked with the
full-topology validation.

## Full-source preparation

The first Spark profile rejected 1,716,480 timestamps because the parser
required two-digit days and months. Both streaming and source preparation now
use the same format for one- and two-digit date fields. The streaming contract
changed, so subsequent streaming runs require a fresh run ID and checkpoints.

The corrected HDFS preparation processed 2,075,259 rows. It wrote 2,049,280 clean
rows and 25,979 rows with missing or nonnumeric active power. Timestamp
rejections were zero. The Spark physical plan and counts are in
`reports/real-sensor-10k-20261124230048/source-prepare-fixed.log`. The
Parquet outputs are under `/energy/runs/source-quality-20261124231318/source-quality/`.
The real replay `real-date-boundary-20261124231349` crossed from December 31 to
January 1. All 200 readings were accepted and all 204 windows matched batch.

## Alert threshold calibration

The first seven full days (2006-12-17 through 2006-12-23) set the threshold.
Spark reused the streaming window calculation on cleaned HDFS readings. The
calibration used five-minute windows, a one-minute slide and at least three
valid readings per window. It used only windows fully contained in each week.
The baseline 95th percentile was 4.3072 kW, rounded up to **4.31 kW** for the
real-data alert rule. The following seven days were evaluated at that value.

| Period | Eligible windows | Above 2.50 kW | Above 4.31 kW |
|---|---:|---:|---:|
| Baseline, Dec 17–23 | 10,076 | 2,854 (28.32%) | 504 (5.00%) |
| Holdout, Dec 24–30 | 10,076 | 2,722 (27.01%) | 542 (5.38%) |

An independent calculation from the original UCI file reproduced all six
counts and the percentile. The holdout includes Christmas week. The rates
describe high electricity use in one household.

The end-to-end check `real-calibrated-20261125` replayed 200 holdout readings
from December 24, starting at row offset 10,600. Spark accepted all 200, and
all 204 Cassandra windows matched batch. Cassandra returned the seven alerts
predicted from the source rows. The run includes a saved dashboard snapshot.

The Spark report is `reports/calibration-20261125/calibration.json`. Reproduce
it after `jobs/prepare.py` with a fresh run ID and this command in the Spark
driver container, replacing the input path with the prepared clean dataset.

```sh
ENERGY_RUN_ID=calibration-20261125 ENERGY_THRESHOLD_KW=2.5 \
  spark-submit /workspace/jobs/calibrate.py \
    --input hdfs://namenode:8020/energy/runs/source-quality-20261124231318/source-quality/clean \
    --baseline-start 2006-12-17
```

## Full topology on the 16 GB PC (26 November)

A teammate's Windows PC (15.9 GB RAM, Docker 11.7 GiB, 4 CPUs, x86_64, WSL 2) ran an
older project copy (commit `658132a`, without the validation campaign). Record:
[evidence/pc16-session-2026-11-26.md](evidence/pc16-session-2026-11-26.md).

- All 13 containers ran together: NameNode, 3 DataNodes, 3 Kafka brokers, Spark master
  and 2 workers, driver, 2 Cassandra nodes (both healthy).
- The UCI file came from a GitHub mirror; its SHA-256 (`4259c9d7…`) equals the local UCI file.
  HDFS stored it as 126.8 MB with replication 2.
- Full-file preparation on the cluster, after the same date-format fix: 2,049,280 clean
  rows, 25,979 rejected, 0 invalid timestamps (identical to the Mac result above).
- Replay of 10,000 messages in 328 s (about 30 messages/s for 100 requested).
- Cassandra: keyspace RF 2, both tables present; `make query` returned windows and one
  alert at the illustrative 2.5 kW threshold (23:50 to 23:55, mean 2.80 kW).
- Not usable as results: several replays shared the `development` run and checkpoints, so
  its metrics (10 duplicates, 3,017 late rows, p95 89.9 s) mix experiments. The streaming
  parser in that copy still used the old date format.
- Not run: the validation campaign (batch comparison, 200k, failures, 1 vs 2 workers).

## Pending

Still required: 200k replay, final full
2-worker/2-active-Cassandra processing, live failure demonstrations, NoSQL
before/after and one-vs-two-worker benchmarks, and >=100 observations for p95.
Record the results of the full-topology tests in the
[validation runbook](FULL_TEST_RUNBOOK.md) on a host with at least 16 GB of RAM.

## Local presentation and editor workflow

The project now opens as a VS Code folder with its `.venv` interpreter and test
configuration. Execution uses the integrated terminal; see VSCODE.md.

A lightweight local dashboard (`make dashboard`) reads the experiment reports and
saved Cassandra rows. An explicit read action queries the running node and saves
its actual response. Reading the smoke-mac experiment through the dashboard API
returned 5 measurements, 9 windows and 1 alert. Saved reads carry a timestamp;
they are not described as continuous live monitoring. No hosting is used.

Sixteen Python tests pass, including seven dashboard report/query checks and a
regression test for the Kafka key and event ID. The final report, slides and
backup video remain later work.
