The five-record fixture is synthetic and authored for these tests. It is not a
subset falsely presented as real UCI observations. Independent arithmetic truths:
normal window mean = 2 kW; injected-spike window mean = 3 kW.

`make test`: event identity, deterministic perturbations, checkpoint contract,
nearest-rank p95/minimum observation requirement, incomplete-download rejection,
and preserving the original startup error while releasing Spark resources.

`make test-spark`: real Spark DataFrame parsing/windowing, rejected measurements,
stateful duplicate handling, checkpoint restart, late-event dropping and a batch
comparison. One memory-limited container uses a file source with Kafka-shaped
messages and file test sinks. It does not certify Kafka, HDFS or Cassandra.

`make smoke-dev`: real replicated Kafka, HDFS, one active Spark worker and one
active Cassandra node after RF=2 schema setup. It uses a fresh synthetic run/topic,
checks three actual queries and compares all nine windows with batch. Detailed
reports are retained. This is a reduced integration check, not final topology
acceptance; see docs/STATUS.md.

Full-cluster acceptance, failure and benchmark evidence must be collected on the
required >=16 GB host. A test pass is not a claim that the complete project passes.

Dashboard tests cover missing/corrupt reports, report path boundaries, validated
query arguments and persistence of the actual query response. Browser checks
exercise the real read action, series/table controls, empty and failure states.
