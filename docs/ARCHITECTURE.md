# Core architecture and data contract

```mermaid
flowchart LR
  U[UCI historical file] --> P[Configurable Python producer]
  P --> K[Kafka: 3 brokers]
  K --> A[Spark audit query]
  A --> D[HDFS delivery journal, including invalid records]
  D --> C[Spark validation + watermarked deduplication]
  C --> H[HDFS accepted Parquet, partitioned by date]
  C --> M[Cassandra measurements by sensor/day]
  H --> W[Spark five-minute sliding windows]
  W --> R[Cassandra windows by sensor/day]
  R --> Q[Query functions and CLI]
  H --> B[Bounded batch reference]
  B --> V[Distributed comparison against Cassandra]
```

One Spark application runs three named Structured Streaming queries. Each has its
own HDFS checkpoint. Audit uses a native file sink, accept has one stateful
operation (deduplication), windows has one stateful operation (aggregation).
There is no pandas processing, full-dataset collect, or new streaming framework.

## Immutable stages and recovery

The accept query writes each micro-batch into a hidden staging directory, then
atomically renames it into `accepted/batch-<id>/event_date=.../`. A replay finds the
completed batch and does not overwrite files that the downstream query may have
already discovered. Cassandra measurement writes then upsert deterministic keys.
If a failure interrupts those writes, the query fails and the micro-batch is
retried on restart. Previously successful writes are replaced; failed writes are
not discarded. Never run concurrent applications against the same run/checkpoints.

The window writer stores full count/sum/mean values, never increment counters.
It is at-least-once delivery into an idempotent sink. Exactly-once end-to-end is
**not claimed** until the fault scenarios have been demonstrated on the full
cluster. Source retention must cover downtime.

A run contract rejects changes to topic, schema, keyspace, shuffle partitions,
window/slide/watermark, threshold or minimum valid sample count on an existing
run. Use a new run ID and topic for a new experiment. Keep compatible checkpoints
when resuming the same experiment. Changing input or perturbation parameters also
requires a new run: the producer writes a replay-plan manifest.

## Three query-first access patterns

1. All measurements for one `(run_id, sensor_id, day)`.
2. Latest N window results within that daily partition (descending window start).
3. Alert windows in that bounded daily partition. The client filters the day's
   window rows; it never scans the complete table or uses ALLOW FILTERING.

`measurements_by_day`: partition `(run_id, sensor_id, day)`; clustering
`(event_time, event_id)`.

`windows_by_day`: partition `(run_id, sensor_id, day)`; clustering `window_start`.
Stores sample count, sum, mean, min, max, threshold and alert flag. Upserting the
same window also removes an obsolete true alert by writing `is_alert=false`;
there is no separate alert table that could keep stale alerts.

Recent results require an explicit day; a later platform may query the previous
partition too when crossing midnight. With RF=2 on two nodes, each partition has
one replica on each node. Placement and replication are not the same as sharding.

## Explicit choices, not professor-imposed values

- Five-minute windows are required. One-minute slide and ten-minute watermark
  are initial choices to justify, not immutable assignment values.
- Initial rule: `mean_kw > 2.5 AND sample_count >= 3`. The threshold is illustrative;
  calibrate on an initial historical reference period, freeze it, and use a new
  experiment ID. Low-coverage windows are stored with their count; an absent or
  invalid measurement is never replaced by zero. A high reading is not a diagnosis.
- Kafka message key is stable event ID, distributing a single household's records
  across partitions. Global order is not promised; event-time processing is used.
- Original date/time is preserved. Spark uses UTC as a deterministic computational
  convention for the dataset's wall-clock labels, **not a claim that UCI provides
  UTC instants**. No unverified DST conversion is applied.

## Evidence and limits

Every raw JSON message, Kafka topic/partition/offset, parsed fields and rejection
reason is in the delivery journal. Accepted unique records live separately.
Quality outputs retain invalid records and valid unique IDs absent from accepted
history. Inspect only after the pipeline is drained; otherwise they can be pending.

Progress JSON records each state's dropped-by-watermark and duplicate counters.
Operator drop counts are not necessarily unique event IDs. Reconcile them with
the delivery/accepted sets. The two stages have independent event-time progress;
compare aggregates against the same accepted records, and investigate any mismatch.
Do not hide an unexpected negative result.

The batch reference uses the accepted replay scope, not all 2 million original
records against a 200,000-record replay. `jobs/prepare.py` separately profiles the
**complete original HDFS source** and preserves rejected rows with reasons.
A quiescent final-replay snapshot can be compared while its last windows remain
provisional. Stopping the producer or waiting on wall time does not close windows.

Streaming emits small Parquet files. Keep accepted files immutable while the
window source/checkpoints reference them; an offline compacted analytical copy
can be built separately. Final partition/file-size measurements remain to collect.

The latency sample measures producer emission to acknowledged measurement write,
first 100 successful rows per sink partition and micro-batch. It does not claim to
measure alert visibility or window-finalisation delay. No p95 is emitted below
100 observations. Query latency separately includes client connection setup.
