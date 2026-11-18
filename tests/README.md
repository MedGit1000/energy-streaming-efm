The five-record fixture is synthetic and authored for these tests. It is not a
subset falsely presented as real UCI observations. Independent arithmetic truths:
normal window mean = 2 kW; injected-spike window mean = 3 kW.

`make test`: event identity, deterministic perturbations, checkpoint contract,
nearest-rank p95 and the minimum observation requirement.

`make test-spark`: real Spark DataFrame parsing/windowing, rejected measurements,
stateful duplicate handling, checkpoint restart, late-event dropping and a batch
comparison. One memory-limited container uses a file source with Kafka-shaped
messages and file test sinks. It does not certify Kafka, HDFS or Cassandra.

Full-cluster acceptance, failure and benchmark evidence must be collected on the
required >=16 GB host. A test pass is not a claim that the complete project passes.
