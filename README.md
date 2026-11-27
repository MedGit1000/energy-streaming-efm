# Energy Streaming

A data pipeline for household electricity readings. It replays measurements through
Kafka, calculates sliding averages and alerts with Spark, and stores a queryable
history in Cassandra.

[VS Code workflow](docs/VSCODE.md) · [Interactive guide · Français](docs/guide.html) · [Architecture](docs/ARCHITECTURE.md) · [Validation status](docs/STATUS.md)

## How it works

```mermaid
flowchart LR
    A[Measurement file] --> B[Python producer]
    B --> C[Kafka]
    C --> D[Spark]
    D --> E[Cassandra]
    E --> F[History and alert queries]
    D --> G[HDFS: data and checkpoints]
```

1. **Replay** measurements at a configurable rate, preserving their original timestamps.
2. **Validate and deduplicate** incoming records using stable event identifiers.
3. **Calculate** five-minute averages, sliding every minute, and apply an alert rule.
4. **Store and query** daily readings, recent windows and alerts by sensor.
5. **Verify** stored results against a batch calculation on the same accepted data.

HDFS retains the received data, accepted records and checkpoints used for recovery.
Cassandra writes use fixed keys so repeating an update does not create a second row.

## Quick start

You need **Git**, **Python 3.12**, **Make**, and **Docker with Compose**.
Open this folder in **VS Code**, choose **Terminal → New Terminal**, and start Docker.
Run the following commands in that integrated terminal:

```bash
git clone https://github.com/MedGit1000/energy-streaming-efm.git
cd energy-streaming-efm
make setup
make image
make test
make smoke-dev
```

`make smoke-dev` runs a small synthetic example through the actual services and
compares the results with batch. The development profile starts services in stages
and uses one active Spark worker and one active Cassandra node during processing.

The example checks **5 unique readings, 9 windows, 1 alert and zero mismatched
windows**. Reports are saved to `reports/<run-id>/`.

To present the results, open a second VS Code terminal:

```bash
make dashboard
```

Visit **http://127.0.0.1:8090**. The local dashboard shows saved measurements,
windows, alerts and batch comparison. **Lire Cassandra** queries the running
services and saves that reading for later presentation. No hosting is needed.

When finished, press **Ctrl+C** in the dashboard terminal, then stop the services:

```bash
make stop-dev
```

Stopping preserves the data and reports.

## Tests

| Command | Checks |
| --- | --- |
| `make test` | Python logic, replay identity, controlled duplicates and error handling |
| `make test-spark` | Spark parsing, window calculations, deduplication, late events and checkpoint recovery |
| `make smoke-dev` | Kafka → Spark → HDFS → Cassandra, service queries and batch comparison |

Run these sequentially. Stop the development services before running the standalone
Spark tests.

The small synthetic pipeline has been verified. Larger real-data replays,
full-cluster failure scenarios and performance benchmarks remain in progress.
See the [validation record](docs/STATUS.md) for measured results.

## Data and configuration

The real-data source is [UCI Individual Household Electric Power Consumption](https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption),
by Georges Hebrail and Alice Berard, licensed under CC BY 4.0. It represents one
household. The test fixture is synthetic.

```bash
.venv/bin/energy download
```

The downloader saves the original archive and records source information and
checksums. Downloaded data and generated reports stay outside Git.

`make setup` creates `.env` from [`.env.example`](.env.example). Use it to configure
the window, watermark, alert threshold and processing limits. Give each independent
experiment a new run ID and Kafka topic; keep its checkpoints when resuming it.
The default 2.5 kW alert threshold is illustrative. Use `ENERGY_THRESHOLD_KW=4.31`
with a fresh run ID and topic for the calibrated real-data evaluation. The
[calibration record](docs/STATUS.md#alert-threshold-calibration) describes how it was measured.

## Project structure

| Path | Purpose |
| --- | --- |
| `src/energy_streaming/` | Producer, transformations, streaming pipeline, Cassandra queries and metrics |
| `jobs/` | Spark jobs for preparation, processing and validation |
| `infra/` · `compose*.yaml` | Images and service configuration |
| `tests/` | Synthetic fixture and automated checks |
| `web/` | Local dashboard interface |
| `docs/` | Usage guide, architecture, data dictionary and evidence |

## Documentation

- [Full validation and results export](docs/FULL_TEST_RUNBOOK.md) — Subject 09 procedure for a host with at least 16 GB of RAM.
- [Defence demo script in French](docs/DEMO_SOUTENANCE.md): the 2-minute live demonstration, checklist and backup plan.
- [Interactive usage guide in French](docs/guide.html) — commands, definitions and examples; open locally in a browser.
- [Architecture](docs/ARCHITECTURE.md) — pipeline stages and design choices.
- [Data dictionary](docs/DATA_DICTIONARY.md) — fields, types, units and quality rules.
- [Development setup](docs/DEVELOPMENT_MAC.md) — staged startup and service configuration.
- [Team responsibilities](docs/TEAM.md) — ownership and handoffs.
- [Provenance](docs/PROVENANCE.md) — data attribution and infrastructure origins.
