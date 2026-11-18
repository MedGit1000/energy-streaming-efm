# Three-person team and concrete handoffs

Names will be added when provided. These are **planned responsibilities**, not a
claim that a teammate has already implemented or validated a feature. Record
actual commits, experiments, decisions and limitations in the final column.

| Member | Substantial responsibility | Concrete work to own | Evidence / acceptance |
|---|---|---|---|
| Member A — project lead (you) | Engine architecture and integration | Own the Kafka producer, Spark streaming pipeline, run contracts and checkpoints; integrate the other two areas; explain the full architecture | End-to-end small replay, same-input comparison, checkpoint restart, integrated launch commands |
| Member B — name pending | Data quality and independent validation | Inspect the original UCI fields/units; review rejection rules; verify hand calculations; calibrate and freeze an alert threshold; run full-source preparation and batch/reference checks | Versioned data dictionary, rejection counts and examples, documented threshold/reference period, batch comparison report |
| Member C — name pending | Cassandra service and resilience/measurement | Review the three queries, keys and RF/consistency; run real history/recent/alerts requests; own Cassandra-node failure and NoSQL before/after experiments; measure latency and distribution | Schema/query explanation, nodetool evidence, write-failure/recovery record, >=100 observations for p95, repeated benchmark results |

## Immediate assignments after the initial engine scaffold

Member A: run the small complete pipeline and resolve integration failures. Keep
all source/contract decisions explicit. Lead the later presentation-platform work.

Member B: independently verify the five-row normal/spike answers, inspect a real
UCI extract and its missing values, and propose a defensible threshold. Do not
simply sign off on values already in the code without checking them.

Member C: execute the three Cassandra queries, explain why each partition key
matches a read, and design a comparable before/after experiment. Test acknowledged
writes under node failure; record failures rather than dropping them.

## Actual contribution log (fill with evidence)

| Member/name | Commit or experiment reference | Work actually completed | Technical question they can answer |
|---|---|---|---|
| A / pending | To fill | To fill | What happens when the stream restarts from its checkpoint? |
| B / pending | To fill | To fill | Why was a measurement rejected, and how was the threshold chosen? |
| C / pending | To fill | To fill | What happens to writes with RF=2 and ONE versus QUORUM? |

Each member must be able to restart the prepared demonstration and understand the
whole chain. Individual responsibilities and the final oral description should
match actual contributions; the initial shared scaffold is not invented personal
contribution evidence.
