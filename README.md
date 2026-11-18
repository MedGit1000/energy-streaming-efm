# Energy Streaming EFM

Core engine for ISMAGI CI3 AI subject 09: replay household electricity readings,
compute five-minute sliding averages and explainable alerts with Spark, persist a
queryable Cassandra history, and verify recovery against a batch reference.

**Current status:** initial core implementation. Pure Python tests and real Spark
component tests are separate from the full-cluster acceptance tests. Read
[docs/ACCEPTANCE.md](docs/ACCEPTANCE.md) before treating any result as submission
validation. No full-cluster benchmark, fault demonstration or end-to-end guarantee
is claimed yet.

Team: [three-person responsibilities and handoffs](docs/TEAM.md).

## Start here

The current development Mac has **8 GB RAM**. Subject 09 needs a **16 GB host**,
about 8 GB allocated to Docker and 25 GB free disk. `make up` checks the host RAM
and refuses to silently launch the complete stack on this Mac. You can still
edit code, run basic tests and use one 2 GB Spark test container here.
An experimental `compose.dev.yaml` keeps all node counts with lower memory budgets;
use `make up-dev` only for the requested resource-limited experiment. The original
professor specification still calls for 16 GB. Its results must be labelled as
development evidence, not silently substituted for final acceptance.

Requirements: Git, Docker Desktop, Python 3.12+ for host development. Spark/Java
and Kafka/Cassandra clients are baked into the image; do not install Java 25 or
PySpark globally to run the project. On ARM, the course's Hadoop x86 image runs in
emulation and is slower.

```bash
make setup
make doctor
make test
make test-spark
```

`make setup` creates the project's virtual environment and copies `.env.example`
only when `.env` is absent. The Spark test image is pinned by digest, not latest.
The original English/French learning guides remain in the course workspace; they
are not a required runtime dependency of this repository.

## Get the original source

```bash
.venv/bin/energy download
```

This downloads the UCI archive into ignored `data/raw/`, extracts exactly the
expected member and writes `data/manifests/uci.json` with URLs, licence,
attribution and checksums. The source covers one real household. Do not commit
the raw archive or generated results. The committed test fixture is synthetic.

## On the required >=16 GB machine

The stack preserves HDFS (1 NameNode, 3 DataNodes), Spark (master, 2 workers),
Kafka (3 brokers, topic RF 2) and Cassandra (2 nodes, RF 2).

```bash
make image
make up
make status
make topic
make upload
make prepare
```

Wait for both Cassandra nodes and all services before processing:
`docker compose exec cassandra1 nodetool status`. Build/download images and input
while internet is available; the prepared demonstration then runs offline.
Stop any old course stack first: it can occupy Jupyter's port 8888.

### First small run: reproducible bounded snapshot

Use a new `ENERGY_RUN_ID` and `ENERGY_TOPIC` in `.env` for each independent
experiment, then recreate the application containers and create that topic.
The initial `.env.example` uses the development run. A checkpoint is never reset
as a shortcut for rerunning the same experiment.

```bash
make replay       # publish 10,000 original records at 100 messages/s
make snapshot     # drain Kafka -> audit -> accepted -> windows, then stop
make batch        # Spark reference on the same accepted records + quality report
make compare      # compare Cassandra windows; nonzero exit if any mismatch
make query        # latest windows on 2006-12-16
make metrics
```

The producer can run before Spark because Kafka retains the messages. This
bounded snapshot is a useful first validation; the required live stream and
failure scenarios follow afterwards.

### Live processing

Terminal 1: `make stream`. Terminal 2: `make replay`. After stopping the producer,
stop only that Spark application, restart it with `make snapshot` to drain stages,
then run batch/compare. Only one application should own a run's checkpoints.
Close a notebook's Spark session before launching other jobs, as in the course.

Three actual service queries:

```bash
docker compose exec jupyter python -m energy_streaming.cli query measurements --day 2006-12-16
docker compose exec jupyter python -m energy_streaming.cli query recent --day 2006-12-16 --limit 10
docker compose exec jupyter python -m energy_streaming.cli query alerts --day 2006-12-16
```

The first two are the subject's explicit queries. Alert windows are our proposed
third query for the common requirement. All reads target a sensor/day partition.

### Controlled experiments

For each scenario, choose a fresh run/topic before starting it. Examples:

```bash
docker compose exec jupyter python -m energy_streaming.cli replay --file /workspace/data/raw/household_power_consumption.txt --count 200000 --rate 100 --duplicate-every 10
# Separate run: delayed original rows, their measurement timestamps unchanged.
docker compose exec jupyter python -m energy_streaming.cli replay --file /workspace/data/raw/household_power_consumption.txt --count 10000 --rate 50 --delay-every 50 --delay-rows 20
# Separate run: labelled synthetic consumption spike, source file unchanged.
docker compose exec jupyter python -m energy_streaming.cli replay --file /workspace/data/raw/household_power_consumption.txt --count 10000 --spike-line 100 --spike-kw 9
```

Late arrival must cross micro-batches and the watermark horizon to test actual
exclusion; a reordered record in the same batch does not prove that. See the
acceptance plan for the two real failure demonstrations and measurement protocol.

The initial threshold 2.5 kW/minimum 3 valid readings is an illustrative rule,
**not a calibrated result or a professor-imposed value**. Calibrate a threshold on
an initial reference period and freeze it before the final evaluation.

## Repository map

- `src/energy_streaming/`: configuration, acquisition, Spark transforms, streaming
  orchestration, immutable HDFS publication, Cassandra service and metrics.
- `jobs/`: Spark entry points for source preparation, streaming, reference, comparison.
- `infra/`, `compose.yaml`: course-derived distributed environment.
- `tests/`: independent known arithmetic and actual Spark state/recovery checks.
- `docs/`: architecture, source dictionary, provenance and pending acceptance tests.
- `.github/workflows/core.yml`: Python checks and Compose validation on pushes/PRs.

Source files, experiment data, logs and reports are intentionally separated from
Git. `make stop` preserves data. Avoid `docker compose down -v`: it removes the
project's volumes, including recovery evidence.

## Design decisions and evidence

[Architecture](docs/ARCHITECTURE.md) · [Data dictionary](docs/DATA_DICTIONARY.md) ·
[Acceptance plan](docs/ACCEPTANCE.md) · [Provenance](docs/PROVENANCE.md)

Official references: [UCI source](https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption),
[Spark streaming guide](https://spark.apache.org/docs/4.3.0/streaming/apis-on-dataframes-and-datasets.html).

## Development override on the 8 GB Mac

`make up-dev` uses `compose.dev.yaml`: three Kafka brokers, two Cassandra nodes,
two one-core Spark workers, HDFS and a lightweight sleeping driver container.
It disables the notebook process, not the Spark engine. Limits can cause OOM or
slow startup; monitor `docker stats` and stop this project with `make stop-dev` if
it is unstable. No unrelated containers should be stopped.

Commands after startup use `docker compose -f compose.yaml -f compose.dev.yaml`
(or the already running services). Do not run standard `make up` on top of the
override: it would recreate the services with the standard larger settings.
The default `make up` remains the course-sized setup.
