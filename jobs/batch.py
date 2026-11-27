"""Calcul par lots de référence et bilan qualité, sur les mesures acceptées du run.

    spark-submit /workspace/jobs/batch.py
"""
import json
import time
from energy_streaming.batch import quality_report, reference
from energy_streaming.config import Settings
from energy_streaming.pipeline import session

settings = Settings.from_env()
spark = session(settings)
debut = time.time()
try:
    reference(spark, settings)
    print(json.dumps(quality_report(spark, settings), indent=2))
    print(f"Durée totale : {time.time() - debut:.1f} s")
finally:
    spark.stop()
