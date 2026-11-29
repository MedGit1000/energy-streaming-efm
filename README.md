# Energy Streaming

**Real-time monitoring of household electricity consumption with Kafka, Spark Structured Streaming, HDFS and Cassandra.**

End-of-module project, subject 09 *Énergie : surveiller une consommation en continu*,
Big Data et NoSQL, CI3 AI, 2026-2027.

[Defence slides](docs/soutenance-efm.pdf) · [Speaker script](docs/script-soutenance.pdf) · [Report (PDF)](docs/rapport/rapport-efm.pdf) · [Live demo script](docs/DEMO_SOUTENANCE.md) · [Validation runbook](docs/FULL_TEST_RUNBOOK.md) · [Results](docs/STATUS.md)

---

## Overview

A household electricity meter records one reading per minute. This project replays
those readings as a live stream and answers three questions continuously:

- **What is the recent consumption?** Five-minute averages, updated every minute.
- **Is it abnormally high?** An alert when the average exceeds a calibrated threshold.
- **Can we trust the result?** Every streamed window is checked against a batch
  recalculation of the same data, including after a failure and a restart.

The source is the public [UCI Individual Household Electric Power Consumption](https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption)
dataset: 2,075,259 minute readings from one household, December 2006 to November 2010.

## Architecture

```mermaid
flowchart TB
    SRC[("UCI dataset<br/>2,075,259 minute readings")]
    PROD["Producer<br/>stable event ID<br/>adjustable rate"]

    subgraph KAFKA["Kafka · 3 brokers"]
        TOPIC["Topic<br/>3 partitions × 2 copies<br/>key = sensor"]
    end

    subgraph SPARK["Spark · 2 workers"]
        direction LR
        AUDIT["① Audit<br/>parse and keep every message"]
        ACCEPT["② Accept<br/>10-min watermark<br/>deduplicate by event ID"]
        WIN["③ Windows<br/>5 min, sliding every 1 min<br/>alert above 4.31 kW"]
        AUDIT --> ACCEPT --> WIN
    end

    subgraph HDFS["HDFS · 3 DataNodes"]
        LAKE[("Raw deliveries<br/>clean Parquet<br/>checkpoints")]
    end

    subgraph CASS["Cassandra · 2 nodes, RF 2"]
        TABLES[("measurements_by_day<br/>windows_by_day")]
    end

    BATCH["Batch reference<br/>same accepted data"]
    DASH["Dashboard<br/>history · windows · alerts"]

    SRC --> PROD -->|JSON messages| TOPIC --> AUDIT
    AUDIT & ACCEPT -.->|Parquet and checkpoints| LAKE
    ACCEPT -->|readings| TABLES
    WIN -->|windows and alerts| TABLES
    LAKE --> BATCH
    BATCH <-->|window-by-window check| TABLES
    TABLES --> DASH

    classDef store fill:#eef0ff,stroke:#1616be,color:#141419
    classDef step fill:#ffffff,stroke:#1616be,color:#141419
    classDef check fill:#fff4e5,stroke:#b35c00,color:#141419
    class SRC,LAKE,TABLES store
    class PROD,TOPIC,AUDIT,ACCEPT,WIN,DASH step
    class BATCH check
```

Solid arrows carry data; dotted arrows are what Spark persists in HDFS so it can
resume after a failure. The batch job closes the loop by recomputing every window
and comparing it with Cassandra.

| Layer | Nodes | Role |
| --- | --- | --- |
| Kafka | 3 brokers, topic of 3 partitions with 2 copies | Receives the replayed readings and keeps them for replay |
| Spark | 1 master, 2 workers of 2 cores | Cleans, deduplicates and aggregates the stream |
| HDFS | 1 NameNode, 3 DataNodes, 16 MB blocks with 2 copies | Stores raw data, clean Parquet and streaming checkpoints |
| Cassandra | 2 nodes, replication factor 2 | Serves the history per sensor and per day |

Every service runs in its own Docker container, so the cluster behaves like a real
distributed system on a single host.

## How the pipeline works

1. **Replay.** A producer sends each reading to Kafka at a configurable rate, with a
   stable event ID and its emission time. Original timestamps are never changed.
2. **Validate.** Spark parses each message, keeps the raw delivery in HDFS and sets
   aside invalid readings with the reason for rejection.
3. **Deduplicate.** Readings are processed in event time with a 10-minute watermark;
   a duplicate event ID is counted only once.
4. **Aggregate.** Five-minute windows sliding every minute. An alert fires when the
   mean exceeds **4.31 kW** with at least 3 readings (the 95th percentile of a reference week).
5. **Store.** Readings and windows are written to Cassandra with fixed keys, so a
   restart rewrites the same rows instead of creating new ones.
6. **Verify.** A batch job recomputes the windows from HDFS and compares them with
   Cassandra, window by window.

## Getting started

**Prerequisites:** Git, Python 3.12, Make, and Docker with Compose. On Windows, work in
an Ubuntu (WSL 2) terminal.

```bash
git clone https://github.com/MedGit1000/energy-streaming-efm.git
cd energy-streaming-efm
make setup      # virtual environment, dependencies and .env
make image      # builds the Spark image (once)
make test       # unit tests, no cluster needed
```

### Quick end-to-end check

```bash
make smoke-dev
```

Runs a small synthetic sample through Kafka, Spark, HDFS and Cassandra with a
lightweight profile, then compares the result with batch. Expected: **5 readings,
9 windows, 1 alert, 0 mismatched windows**. Stop the services with `make stop-dev`;
data and reports are kept.

### Full validation campaign

```bash
make campagne
```

Starts the full cluster and runs every experiment in order (about 2 h 30, unattended).
Each phase writes its evidence to `reports/<campagne>/` and one verdict line to
`verdicts.txt`. The step-by-step procedure is in [docs/FULL_TEST_RUNBOOK.md](docs/FULL_TEST_RUNBOOK.md).

| Phase | What it demonstrates |
| --- | --- |
| `cluster` | All nodes up; the source file in HDFS with its blocks and copies (`hdfs fsck`) |
| `prepare` | The full file cleaned by Spark in HDFS; rejected rows kept with their reason |
| `200k` | 200,000-reading replay, stream vs batch comparison, p95 end-to-end delay |
| `defauts` | Injected duplicates and late events, counted |
| `reprise` | **Failure 1:** the stream is killed mid-replay and resumes from its checkpoints |
| `cassandra` | **Failure 2:** one Cassandra node stopped; reads and writes at ONE vs QUORUM |
| `workers` | Scaling from 1 to 2 Spark workers, median of 3 runs |
| `nosql` | Data placement across Cassandra nodes and a before/after query comparison |
| `export` | Packages all results into a single zip (always the last step) |

A single phase can be rerun with `make campagne PHASE=<phase>`. Always finish with:

```bash
make campagne PHASE=export
```

## Presenting the results

```bash
make dashboard
```

Opens a local dashboard at **http://127.0.0.1:8090**: experiment selector, counters
at each pipeline stage, power chart with windows and alerts, the stream vs batch
verdict, and a live **Lire Cassandra** query. **Mode soutenance** fits it to a projector.

Commands used during the live demonstration, following the course practicals:

| Command | What it shows |
| --- | --- |
| `make repartition` | HDFS blocks and copies, Kafka partitions and leaders, Cassandra nodes and key placement |
| `make panne-flux`, then `make reprise-flux RUN=<run>` | The stream stops and resumes from its checkpoint |
| `make panne-cassandra`, `make lecture-one RUN=<run>`, `make lecture-quorum RUN=<run>`, `make retour-cassandra` | One node down: ONE still answers, QUORUM is refused |
| `make un-worker`, `make deux-workers` | Running with one, then two Spark workers |

`make help` lists every available target.

## Results

| Check | Result |
| --- | --- |
| Full source file prepared by Spark | 2,075,259 rows: 2,049,280 clean, 25,979 rejected (missing power), 0 invalid timestamps |
| Real replay of 10,000 readings | 9,998 accepted, **10,004 windows, 0 mismatches** with batch, resumed from checkpoints |
| Calibrated alert rule | 4.31 kW threshold; 200-reading holdout replay, 204 windows, 0 mismatches, 7 expected alerts found |
| Full cluster | All 13 containers running together: 3 brokers, 2 workers, 3 DataNodes, 2 Cassandra nodes |

Full validation campaign (`validation-20261128-150331`, 16 GB Windows PC, full topology,
28 November 2026):

| Phase | Result |
| --- | --- |
| 200,000-reading replay | 196,268 accepted, 3,732 rejected (missing power); **196,285 windows, 1 mismatch** with batch; p95 emission to Cassandra 18.8 s over 111,713 observations |
| Injected duplicates | 220 delivered, 20 removed, 200 accepted, 0 mismatches |
| Late events (64 min) | 18 dropped by the 10 min watermark and counted (8 at acceptance, 10 at the window stage); the 10 window-stage drops explain the 10 windows that differ from batch |
| Driver killed mid-replay | Resumed from its checkpoints: 10,000 delivered, 9,998 accepted, 0 lost, 0 mismatches |
| One Cassandra node stopped | ONE: stream kept writing, reads and writes succeed. QUORUM: refused (2 replicas required, 1 alive). 10,004/10,004 windows, 0 mismatches after recovery |
| 1 vs 2 Spark workers (median of 3) | Batch over 2 M rows 106.2 s vs 74.2 s; draining 20,000 messages 158.5 s vs 147.5 s |
| Cassandra query | 10 latest windows: 3.61 ms ascending vs 4.05 ms descending (no gain at this size); p95 98 ms over 100 reads |

Open points: the single mismatch in the 200k replay is not explained (its detail stayed in
HDFS), and one 2-worker drain trial took 9,692 s because the host most likely went to sleep.
Details, methods and open points are in [docs/STATUS.md](docs/STATUS.md).

## Tests

| Command | Scope |
| --- | --- |
| `make test` | 20 unit tests: parsing, replay identity, duplicates, error handling, dashboard |
| `make test-spark` | Spark parsing, windows, deduplication, late events and checkpoint recovery |
| `make smoke-dev` | Kafka → Spark → HDFS → Cassandra on a synthetic sample, compared with batch |

## Data and configuration

The dataset is by Georges Hebrail and Alice Berard, UCI Machine Learning Repository,
licensed under CC BY 4.0. Download it with `.venv/bin/energy download`; the downloader
records the source and checksums. Data and generated reports are kept out of Git.

Settings (window, watermark, threshold, throughput limits) are in `.env`, created from
[`.env.example`](.env.example) by `make setup`. Each independent experiment should use a
new run ID and Kafka topic; a resumed experiment keeps its checkpoints.

## Repository layout

| Path | Contents |
| --- | --- |
| `src/energy_streaming/` | Producer, transformations, streaming pipeline, Cassandra access, metrics, dashboard server |
| `jobs/` | Spark jobs: preparation, streaming, batch, comparison, validation, calibration, benchmark |
| `scripts/` | Validation campaign, results export, development startup |
| `infra/`, `compose*.yaml` | Container images and cluster configuration |
| `tests/` | Synthetic fixture and automated tests |
| `web/` | Dashboard interface |
| `docs/` | Slides, report, demo script, runbook, architecture and evidence |

## Documentation

| Document | Description |
| --- | --- |
| [Defence slides](docs/soutenance-efm.pdf) | 16 slides for the oral (French). Present from [docs/presentation/index.html](docs/presentation/index.html) in Chrome: 5 animated simulations, → to step, F full screen, N script, R replay |
| [Speaker script](docs/script-soutenance.pdf) | What each member says on each slide, one page per slide |
| [Study notebook](docs/carnet-efm.html) | Course notions, simulations and prepared answers to likely questions |
| [Report](docs/rapport/rapport-efm.pdf) | Project report (French) |
| [Live demo script](docs/DEMO_SOUTENANCE.md) | Two-minute demonstration with a failure (French) |
| [Validation runbook](docs/FULL_TEST_RUNBOOK.md) | Fresh clone, campaign and export (French) |
| [Architecture](docs/ARCHITECTURE.md) | Pipeline stages and design choices |
| [Data dictionary](docs/DATA_DICTIONARY.md) | Fields, types, units and quality rules |
| [Usage guide](docs/guide.html) | Commands and definitions, interactive (French) |
| [Team](docs/TEAM.md) · [Provenance](docs/PROVENANCE.md) | Responsibilities and data attribution |
