"""spark-submit jobs/stream.py [--drain-and-exit]."""
import argparse
from energy_streaming import cassandra_io
from energy_streaming.config import Settings
from energy_streaming.pipeline import session, start

parser = argparse.ArgumentParser()
parser.add_argument("--drain-and-exit", action="store_true", help="Snapshot replay already in Kafka; process all available stages and stop")
args = parser.parse_args()
settings = Settings.from_env()
# Finish schema setup before reserving executor memory on a small development host.
cassandra_io.initialise(settings)
spark = session(settings)
pipeline = None
try:
    pipeline = start(spark, settings)
    if pipeline is not None and args.drain_and_exit:
        pipeline.drain()
    else:
        pipeline.await_termination()
finally:
    if args.drain_and_exit:
        pipeline.stop()
    spark.stop()
