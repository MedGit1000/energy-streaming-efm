# Energy Streaming

End-of-module Big Data project, subject 09 *Énergie : surveiller une consommation en continu*
(Big Data et NoSQL, CI3 AI, 2026-2027). It replays household electricity readings through
Kafka, calculates sliding averages and alerts with Spark Structured Streaming, keeps data
and checkpoints in HDFS, stores a queryable history in Cassandra, and checks the stream
against a batch reference.

[Defence slides](docs/carnet-efm.html) · [Report (PDF)](docs/rapport/rapport-efm.pdf) · [Live demo script](docs/DEMO_SOUTENANCE.md) · [Full test runbook](docs/FULL_TEST_RUNBOOK.md) · [Validation status](docs/STATUS.md)

## How it works

```mermaid
flowchart LR
    A[UCI measurement file] --> B[Python producer]
    B --> C[Kafka: 3 brokers]
    C --> D[Spark: 2 workers]
    D --> E[Cassandra: 2 nodes, RF 2]
    E --> F[History, windows and alerts]
    D --> G[HDFS: raw data, Parquet, checkpoints]
    G --> H[Batch reference and comparison]
```

1. **Replay** measurements at a configurable rate, with a stable event ID and an emission time, keeping original timestamps.
2. **Validate and deduplicate** records (event time, 10-minute watermark, deduplication by event ID).
3. **Calculate** five-minute averages sliding every minute and apply the alert rule (mean above 4.31 kW, at least 3 readings).
4. **Store and query** daily readings, recent windows and alerts by sensor; writes use fixed keys, so a replay rewrites the same rows.
5. **Verify** the stored windows against a batch calculation on the same accepted data.

The cluster follows the professor's project cluster: HDFS with 1 NameNode and 3 DataNodes
(16 MB blocks, 2 copies), Spark with 1 master and 2 workers of 2 cores, Kafka with
3 brokers (topic of 3 partitions, 2 copies), Cassandra with 2 nodes (RF 2).

## Two ways to run it

You need **Git**, **Python 3.12**, **Make** and **Docker with Compose**. On Windows, use an
**Ubuntu (WSL 2)** terminal, never PowerShell.

```bash
git clone https://github.com/MedGit1000/energy-streaming-efm.git
cd energy-streaming-efm
make setup
```

### Full cluster and validation campaign (PC with 16 GB of RAM)

This is the run that produces the results shown at the defence. Follow
[docs/FULL_TEST_RUNBOOK.md](docs/FULL_TEST_RUNBOOK.md):

```bash
make campagne
```

It runs every phase in order (about 2 h 30, unattended) and writes the evidence to
`reports/<campagne>/`, with one verdict line per phase in `verdicts.txt`:

| Phase | What it shows |
| --- | --- |
| `cluster` | Full topology up; UCI file in HDFS, `hdfs fsck` blocks and copies |
| `prepare` | Full 2,075,259-row file cleaned by Spark in HDFS, rejects kept with their reason |
| `200k` | 200,000-reading replay, stream vs batch comparison, p95 end-to-end delay |
| `defauts` | Injected duplicates and late events, counted |
| `reprise` | Failure 1: the stream is killed mid-replay and resumes from its checkpoints |
| `cassandra` | Failure 2: one Cassandra node stopped, reads and writes at ONE vs QUORUM |
| `workers` | 1 vs 2 Spark workers, median of 3 runs |
| `nosql` | `nodetool status`, `getendpoints`, Cassandra before/after |
| `export` | **Last step:** one results zip to share |

Rerun a single phase with `make campagne PHASE=<phase>`. Always finish with the export:

```bash
make campagne PHASE=export
```

### Development and rehearsal (8 GB machine)

```bash
make image
make test
make smoke-dev
```

`make smoke-dev` runs a small synthetic example through the real services in a reduced
topology (one active Spark worker and one active Cassandra node during processing) and
checks **5 unique readings, 9 windows, 1 alert and zero mismatched windows**. Stop with
`make stop-dev`; data and reports are kept.

## Defence material

| File | Use |
| --- | --- |
| [docs/carnet-efm.html](docs/carnet-efm.html) | The 8 slides timed for the 8-minute oral, plus annexes (S1 to S4 recaps, simulations) and a long-form notebook. Open it in a browser; **Précédent / Suivant** or the arrow keys move between slides. |
| [docs/soutenance-efm.pdf](docs/soutenance-efm.pdf) | The same 8 slides as a PDF |
| [docs/rapport/rapport-efm.pdf](docs/rapport/rapport-efm.pdf) | The project report (French), with Annex A to fill from the campaign results |
| [docs/DEMO_SOUTENANCE.md](docs/DEMO_SOUTENANCE.md) | The 2-minute live demonstration with a failure, step by step, and the backup plan |
| `make dashboard` | Local dashboard on http://127.0.0.1:8090: runs, pipeline counters, power chart, batch check, live **Lire Cassandra** read and a **Mode soutenance** for the projector |

Measured values that are still pending live in one place in each file: the
`donnees-soutenance` block at the top of `docs/carnet-efm.html`, and Annex A of the report.

### Course-style commands for the demo

| Command | Shows |
| --- | --- |
| `make repartition` | `hdfs dfsadmin -report`, `hdfs fsck`, `kafka-topics --describe`, `nodetool status` and `getendpoints` |
| `make panne-flux` then `make reprise-flux RUN=<run>` | Kill the stream, resume from the checkpoint |
| `make panne-cassandra`, `make lecture-one RUN=<run>`, `make lecture-quorum RUN=<run>`, `make retour-cassandra` | One Cassandra node down: ONE answers, QUORUM is refused with RF 2 |
| `make un-worker` / `make deux-workers` | Scaling from 1 to 2 Spark workers |

`make help` lists every target.

## Tests

| Command | Checks |
| --- | --- |
| `make test` | 20 Python tests: logic, replay identity, controlled duplicates, error handling and the dashboard |
| `make test-spark` | Spark parsing, window calculations, deduplication, late events and checkpoint recovery |
| `make smoke-dev` | Kafka → Spark → HDFS → Cassandra, service queries and batch comparison |

Run them one after the other, and stop the development services before the standalone Spark tests.

## Status

Verified: the synthetic pipeline; real-data replays of 200 and 10,000 readings with zero
mismatched windows against batch; full-file preparation (2,049,280 clean rows, 25,979
rejected); the 4.31 kW calibration; and, on the 16 GB PC, all 13 containers of the full
topology running together. Pending: the validation campaign on the full topology
(200k replay, live failures, 1 vs 2 workers, p95 delay). See [docs/STATUS.md](docs/STATUS.md).

## Data and configuration

The real-data source is [UCI Individual Household Electric Power Consumption](https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption),
by Georges Hebrail and Alice Berard, licensed under CC BY 4.0. It represents one
household. The test fixture is synthetic.

```bash
.venv/bin/energy download
```

The downloader saves the original archive and records source information and checksums.
Downloaded data and generated reports stay outside Git.

`make setup` creates `.env` from [`.env.example`](.env.example) to configure the window,
watermark, alert threshold and processing limits. Give each independent experiment a new
run ID and Kafka topic; keep its checkpoints when resuming it. The default 2.5 kW threshold
is illustrative; the campaign uses the calibrated **4.31 kW**
([calibration record](docs/STATUS.md#alert-threshold-calibration)).

## Project structure

| Path | Purpose |
| --- | --- |
| `src/energy_streaming/` | Producer, transformations, streaming pipeline, Cassandra queries, metrics and dashboard server |
| `jobs/` | Spark jobs: preparation, streaming, batch, comparison, validation, calibration, Cassandra benchmark |
| `scripts/` | Validation campaign (`full-validation.sh`), results export, development startup |
| `infra/` · `compose*.yaml` | Images and service configuration |
| `tests/` | Synthetic fixture and automated checks |
| `web/` | Dashboard interface |
| `docs/` | Slides, report, demo script, runbook, architecture, data dictionary and evidence |

## Documentation

- [Full test runbook](docs/FULL_TEST_RUNBOOK.md): fresh clone, `make campagne`, export (French).
- [Live demo script](docs/DEMO_SOUTENANCE.md): the 2-minute demonstration with a failure (French).
- [Interactive usage guide](docs/guide.html): commands, definitions and examples (French).
- [Architecture](docs/ARCHITECTURE.md): pipeline stages and design choices.
- [Data dictionary](docs/DATA_DICTIONARY.md): fields, types, units and quality rules.
- [Development setup](docs/DEVELOPMENT_MAC.md) and [VS Code workflow](docs/VSCODE.md).
- [Team responsibilities](docs/TEAM.md) and [provenance](docs/PROVENANCE.md).
