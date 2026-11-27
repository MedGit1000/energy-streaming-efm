# Full-cluster acceptance: evidence still to collect

Follow the [full validation runbook](FULL_TEST_RUNBOOK.md) on a host with
at least 16 GB of RAM. Prior development results are recorded in [STATUS.md](STATUS.md).

| Requirement | Procedure / retained evidence |
|---|---|
| Reproducibility | Clone repo, copy .env, build images online once; later run prepared environment offline |
| Distributed preparation | Full source in HDFS; `make prepare`; explain plan; source/rejected counts |
| HDFS replication | `hdfs fsck /energy -files -blocks -locations`; confirm copies |
| Spark | Two workers visible; executors, tasks and shuffle captured |
| Kafka | Topic describe: 3 partitions, RF 2, leaders and ISR |
| Cassandra | `nodetool status`, getendpoints for a sensor/day; RF 2 |
| Core replay | 200k on the full topology after the 10k development check. Use `ENERGY_THRESHOLD_KW=4.31` with a fresh run ID and topic. Capture real history, recent windows and alerts. |
| Manual truth | Fixture normal mean 2 kW, spike mean 3 kW; known IDs and valid counts |
| Duplicate | New run/topic; `--duplicate-every 10`; compare distinct accepted records and batch |
| Late events | New run/topic; `--delay-every ... --delay-rows ...`; set offsets/rate so events arrive across micro-batches; inspect watermark. Same-batch reordering does not prove late-data behaviour |
| Restart | Kill only the streaming process (not all databases), keep producer/Kafka running, restart identical run/checkpoints, drain, batch, compare |
| Cassandra write failure | Stop cassandra2 while writing. Explicit ONE then QUORUM experiment; preserve failures, restart node and processing; no swallowed write exceptions |
| Idempotence | Repeat the same replay plan and resume; counts/sums must be reconciled under the stated watermark policy. HDFS accepted batch files must not be overwritten |
| Performance | Same machine/volume/query, >=3 trials, median/cache state; >=100 latency observations; measure both input volumes and one vs two workers |
| NoSQL before/after | Pick an experiment with the same question/result and documented schema/partition change; final queries bounded, no ALLOW FILTERING. This experiment is not yet measured |
| Source quality | Raw source unchanged, licence/attribution recorded, all rejected rows retained |
| Limits | One household, synthetic injected faults labelled, no proven citywide scale or automatic fault diagnosis |

## Fault commands (on the prepared 16 GB host)

Run `make stream` in its own terminal. Find **that** process with
`docker compose exec jupyter pgrep -af '/workspace/jobs/stream.py'`, then kill its
PID (`kill -9 <verified-pid>`). Restart with `make stream`; do not delete checkpoints.
Do not guess a PID or kill unrelated applications.

`docker compose stop cassandra2` / `docker compose start cassandra2` operate only
this project's node. After the current streaming process stops, change
ENERGY_CONSISTENCY and recreate the driver container to apply it. Keep the run
contract/data settings stable. Explain the relationship between RF=2 and quorum.

## Delivery remains separate

Later: report 6–10 pages, 6–8 slides, offline demonstration, backup video 2–3 minutes,
eight-minute oral with a technical answer and identifiable contribution per member.
The engine is intentionally reusable from a future presentation platform; no UI
framework, cloud service, paid API, GPU or extra database is introduced here.
