SHELL := /bin/bash
COMPOSE := docker compose
BASE_IMAGE := quay.io/jupyter/pyspark-notebook@sha256:aa260fd372d1eb5cc23ba3716ac27ff091c07a9cdb7b483199e91158d95b73a9

.PHONY: help setup doctor test test-spark image up stop status topic upload prepare stream snapshot replay batch compare metrics query
help:
	@echo 'Installer et tester : setup doctor test test-spark image'
	@echo 'Cluster complet (16 Go) : up stop status ; développement (8 Go) : up-dev smoke-dev stop-dev status-dev'
	@echo 'Pipeline : topic upload prepare stream snapshot replay batch compare validate metrics query dashboard export-validation'
	@echo 'Montrer la répartition (cluster README, section 6) :'
	@echo '  repartition = hdfs-rapport hdfs-blocs kafka-topic cassandra-noeuds cassandra-cle'
	@echo 'Provoquer une panne (section 7) : panne-flux reprise-flux panne-cassandra retour-cassandra lecture-one lecture-quorum'
	@echo "Passage à l'échelle (section 8) : un-worker deux-workers workers"
	@echo 'Variables : RUN=<run> SEUIL=<kW> SENSOR=$(SENSOR) DAY=$(DAY) FICHIER=$(FICHIER) KS=$(KS) NOEUD=$(NOEUD)'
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

.PHONY: dashboard
dashboard:
	PYTHONPATH=src .venv/bin/python -m energy_streaming.dashboard

.PHONY: export-validation
export-validation:
	python3 scripts/export_validation.py "$${SUITE:?Set SUITE to the validation campaign ID}"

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

# --- Commandes du cours : répartition, pannes, passage à l'échelle ----------------
# Les mêmes commandes que le README du cluster (sections 6 à 8), avec les noms du projet.
# Exemple : make cassandra-cle RUN=real-calibrated-20261125 DAY=2006-12-24
RUN ?=
SENSOR ?= house01
DAY ?= 2006-12-16
FICHIER ?= /energy/raw/household_power_consumption.txt
KS ?= energy
NOEUD ?= cassandra2
TOPIC ?= energy-$(RUN)
SEUIL ?=        # même seuil qu'au démarrage du run, sinon le contrat refuse la reprise (ex. 4.31)
CQL_CLE = run_id='$(RUN)' AND sensor_id='$(SENSOR)' AND day='$(DAY)'
need-run = @test -n "$(RUN)" || { echo 'Précisez le run : make $@ RUN=<identifiant du run>'; exit 2; }

.PHONY: repartition hdfs-rapport hdfs-blocs kafka-topic cassandra-noeuds cassandra-cle
repartition: hdfs-rapport hdfs-blocs kafka-topic cassandra-noeuds cassandra-cle
	@echo 'Spark : http://localhost:4040, onglet Executors (tâches et shuffle de chaque worker)'
hdfs-rapport:   ## les DataNodes vivants et leur espace
	$(COMPOSE) exec -T namenode hdfs dfsadmin -report
hdfs-blocs:     ## chaque bloc de 16 Mo et les 2 DataNodes qui en gardent une copie
	$(COMPOSE) exec -T namenode hdfs fsck $(FICHIER) -files -blocks -locations
kafka-topic:    ## le leader et les 2 copies de chacune des 3 partitions
	$(need-run)
	$(COMPOSE) exec -T kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic $(TOPIC)
cassandra-noeuds: ## UN = Up Normal ; Owns = part des données de chaque nœud
	$(COMPOSE) exec -T cassandra1 nodetool status $(KS)
cassandra-cle:  ## les nœuds qui portent la partition (run, capteur, jour)
	$(need-run)
	$(COMPOSE) exec -T cassandra1 nodetool getendpoints $(KS) windows_by_day '$(RUN):$(SENSOR):$(DAY)'

.PHONY: panne-flux reprise-flux panne-cassandra retour-cassandra lecture-one lecture-quorum
panne-flux:     ## arrêt brutal (kill -9) du driver du flux ; Kafka et les checkpoints restent
	-$(COMPOSE) exec -T jupyter pgrep -af /workspace/jobs/stream.py
	$(COMPOSE) exec -T jupyter pkill -KILL -f /workspace/jobs/stream.py
reprise-flux:   ## même run, mêmes checkpoints : le flux repart de ses offsets
	$(need-run)
	$(COMPOSE) exec -e ENERGY_RUN_ID=$(RUN) -e ENERGY_TOPIC=$(TOPIC) $(if $(SEUIL),-e ENERGY_THRESHOLD_KW=$(SEUIL)) jupyter spark-submit /workspace/jobs/stream.py
panne-cassandra:
	$(COMPOSE) stop $(NOEUD)
	$(COMPOSE) exec -T cassandra1 nodetool status $(KS)
retour-cassandra:
	$(COMPOSE) start $(NOEUD)
	@echo 'Attendre que nodetool status affiche de nouveau 2 nœuds UN (make cassandra-noeuds).'
lecture-one lecture-quorum: ## ONE répond avec un nœud ; QUORUM échoue si l'autre est arrêté (RF 2)
	$(need-run)
	-$(COMPOSE) exec -T cassandra1 cqlsh -e "CONSISTENCY $(if $(filter lecture-one,$@),ONE,QUORUM); SELECT window_start, sample_count, mean_kw, is_alert FROM $(KS).windows_by_day WHERE $(CQL_CLE) LIMIT 5;"

.PHONY: un-worker deux-workers workers
un-worker:
	$(COMPOSE) stop spark-worker2
	@$(MAKE) --no-print-directory workers
deux-workers:
	$(COMPOSE) start spark-worker2
	@$(MAKE) --no-print-directory workers
workers:        ## workers vus par le master Spark (http://localhost:8080)
	@curl -fsS http://127.0.0.1:8080/json/ | python3 -c 'import json, sys; w = json.load(sys.stdin)["workers"]; [print(x["host"], x["state"], x["cores"], "cœurs") for x in w]'

# Campagne de validation complète (PC de 16 Go) : docs/FULL_TEST_RUNBOOK.md
# make campagne (toutes les phases) ou make campagne PHASE=200k (une phase)
.PHONY: campagne
campagne:
	bash scripts/full-validation.sh $(PHASE)
