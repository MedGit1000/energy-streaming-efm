SHELL := /bin/bash
COMPOSE := docker compose
ENGINE := energy-streaming-efm/engine:0.1.0
BASE_IMAGE := quay.io/jupyter/pyspark-notebook@sha256:aa260fd372d1eb5cc23ba3716ac27ff091c07a9cdb7b483199e91158d95b73a9

.PHONY: help setup doctor test test-spark image up stop status topic upload prepare stream snapshot replay batch compare metrics query
help:
	@echo 'setup doctor test test-spark image up up-dev smoke-dev stop stop-dev status topic upload prepare stream snapshot replay batch compare validate metrics query'
setup:
	@test -f .env || cp .env.example .env
	python3.12 -m venv .venv
	.venv/bin/python -m pip install -e . -r requirements-dev.txt

doctor:
	PYTHONPATH=src python3 -m energy_streaming.cli doctor

test:
	PYTHONPATH=src .venv/bin/python -m pytest -q

# Uses cached base image, one 2 GiB container; no Kafka/Cassandra cluster.
# local[2] is strictly for development tests, never the project submission.
test-spark:
	docker run --rm --memory 2g -v "$(CURDIR):/workspace" -w /workspace -e PYTHONPATH=/workspace/src --entrypoint /usr/local/spark/bin/spark-submit $(BASE_IMAGE) --master 'local[2]' --driver-memory 768m tests/spark_check.py

image:
	$(COMPOSE) build jupyter

up:
	@PYTHONPATH=src python3 -c 'from energy_streaming.cli import doctor; import sys; d=doctor(); print(d); sys.exit(0 if d["full_cluster_ram_requirement_met"] else "Full subject 09 cluster requires a host with at least 16 GiB RAM.")'
	$(COMPOSE) up -d

stop:
	$(COMPOSE) stop
status:
	$(COMPOSE) ps

topic:
	$(COMPOSE) exec jupyter python -m energy_streaming.cli init-topic

upload:
	$(COMPOSE) exec namenode hdfs dfs -mkdir -p /energy/raw
	$(COMPOSE) exec namenode hdfs dfs -put -f /donnees/household_power_consumption.txt /energy/raw/

prepare:
	$(COMPOSE) exec jupyter spark-submit /workspace/jobs/prepare.py
stream:
	$(COMPOSE) exec jupyter spark-submit /workspace/jobs/stream.py
snapshot:
	$(COMPOSE) exec jupyter spark-submit /workspace/jobs/stream.py --drain-and-exit
replay:
	$(COMPOSE) exec jupyter python -m energy_streaming.cli replay --file /workspace/data/raw/household_power_consumption.txt --count 10000 --rate 100
batch:
	$(COMPOSE) exec jupyter spark-submit /workspace/jobs/batch.py
compare:
	$(COMPOSE) exec jupyter spark-submit /workspace/jobs/compare.py
validate:
	$(COMPOSE) exec jupyter spark-submit /workspace/jobs/validate.py
metrics:
	$(COMPOSE) exec jupyter python -m energy_streaming.cli metrics
query:
	$(COMPOSE) exec jupyter python -m energy_streaming.cli query recent --day 2006-12-16

.PHONY: up-dev up-dev-full stop-dev status-dev smoke-dev validate
up-dev:
	bash scripts/dev-up.sh
up-dev-full:
	$(COMPOSE) -f compose.yaml -f compose.dev.yaml up -d
smoke-dev: up-dev
	bash scripts/smoke-dev.sh
stop-dev:
	$(COMPOSE) -f compose.yaml -f compose.dev.yaml stop
status-dev:
	$(COMPOSE) -f compose.yaml -f compose.dev.yaml ps
