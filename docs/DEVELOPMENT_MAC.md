# Development on the 8 GiB Mac

Host: ARM64 Mac, 8 GiB physical RAM. Docker VM: about 3.82 GiB usable.
The professor specifies a 16 GB team computer for subject 09. We develop here
with explicit resource limits and staged execution; the original topology remains
in `compose.yaml` for its final validation.

## Routine start

Run `make image` once, then `make smoke-dev`. Use `make stop-dev` to release memory
without removing any volumes. The smoke check is synthetic, not the original UCI
input or a throughput benchmark.

`make up-dev` performs these stages:

1. Pause this project's Kafka and Spark workers to free memory.
2. Start HDFS, the sleeping driver and both Cassandra nodes; wait for health.
3. Initialise/verify the RF=2 keyspace and tables before computation.
4. Pause Cassandra 2; start all three Kafka brokers and one Spark worker.
5. Process with consistency ONE and one executor. Worker 2 stays paused.

This deliberately reduces the active development topology. It cannot prove the
final two-worker/two-active-Cassandra requirement. No unrelated containers are
stopped and no global Docker memory setting is changed. Start it when no project
job is actively using those services.

## Measured findings and fixes

- All required service counts reached running state, both Cassandra nodes became
  healthy and both Spark workers registered. Starting computation with them all
  active subsequently caused Cassandra OOM exits. Idle startup is not acceptance.
- Kafka's default 128 MiB log-cleaner buffer did not fit the tiny heap. The override
  uses a 16 MiB buffer, 128 MiB heap and fewer I/O threads.
- Kafka volumes initially lacked permissions. A bounded root init service sets
  their ownership to UID 1000; this fix also applies to standard Compose.
- A 450 MiB executor heap with SerialGC reported only 456,130,560 usable bytes,
  below Spark's 471,859,200-byte minimum. The dev executor now uses 512 MiB.
- Cassandra native buffers, allocator arenas, GC threads and cache sizes are
  bounded in addition to its heap. The wrapper checks each YAML key before editing
  and invokes the image's original entrypoint.
- Schema setup timed out during constrained startup. It is now a separate phase;
  ordinary restarts verify existing tables instead of issuing unnecessary DDL.
  The timeout is not presented as proof of a schema-quorum requirement.
- Hadoop remains the course's x86 image under ARM emulation. The engine uses the
  native ARM variant of its pinned Spark base image.

Watch actual service health, OOM flags and `docker stats`, not just container
existence. `make up-dev-full` is an explicit experiment retaining every configured
node; it is not the routine startup command. Larger real-data replays, failure
demonstrations and performance acceptance remain separate measured work.
