"""Lancer le traitement en flux sur le cluster : Kafka -> Spark -> HDFS et Cassandra.

- Sans option, le flux tourne jusqu'à Ctrl+C ou jusqu'à un arrêt brutal ; relancé avec le
  même ENERGY_RUN_ID, il repart de ses checkpoints HDFS.
- Avec --drain-and-exit, il traite tout ce qui attend dans Kafka puis s'arrête : c'est la
  reprise utilisée avant chaque comparaison flux / batch.

    spark-submit /workspace/jobs/stream.py
    spark-submit /workspace/jobs/stream.py --drain-and-exit
"""
import argparse
import time
from energy_streaming import cassandra_io
from energy_streaming.config import Settings
from energy_streaming.pipeline import session, start

parser = argparse.ArgumentParser()
parser.add_argument("--drain-and-exit", action="store_true", help="Snapshot replay already in Kafka; process all available stages and stop")
args = parser.parse_args()
settings = Settings.from_env()
# Le schéma Cassandra d'abord : sur une petite machine, avant de réserver les exécuteurs.
cassandra_io.initialise(settings)
spark = session(settings)
debut = time.time()
pipeline = None
try:
    pipeline = start(spark, settings)
    if args.drain_and_exit:
        pipeline.drain()
        print(f"Durée totale : {time.time() - debut:.1f} s (reprise et vidage)", flush=True)
    else:
        pipeline.await_termination()
finally:
    if pipeline is not None and args.drain_and_exit:
        pipeline.stop()
    spark.stop()
