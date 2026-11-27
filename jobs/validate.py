"""Après un rejeu vidé : référence batch, bilan qualité et comparaison flux / batch.

Une seule session Spark pour les trois étapes. Code de sortie 1 au moindre écart.

    spark-submit /workspace/jobs/validate.py
"""
import json
import time
from pathlib import Path
from energy_streaming.batch import reference, quality_report, compare
from energy_streaming.config import Settings
from energy_streaming.pipeline import session
from energy_streaming.storage import write_json_atomic

settings = Settings.from_env()
spark = session(settings)
debut = time.time()
try:
    reference(spark, settings)
    quality = quality_report(spark, settings)
    result = compare(spark, settings)
    destination = Path(settings.reports) / settings.run_id
    write_json_atomic(destination / "quality.json", quality)
    write_json_atomic(destination / "comparison.json", result)
    print(json.dumps({"quality": quality, "comparison": result}, indent=2))
    print(f"Fenêtres attendues : {result['expected_windows']}, stockées : {result['stored_windows']}, "
          f"écarts : {result['mismatched_windows']}")
    print(f"Durée totale : {time.time() - debut:.1f} s")
    if result["mismatched_windows"]:
        raise SystemExit(1)
finally:
    spark.stop()
