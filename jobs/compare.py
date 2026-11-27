"""Comparer les fenêtres de Cassandra au calcul par lots ; code de sortie 1 au moindre écart.

    spark-submit /workspace/jobs/compare.py
"""
import json
from energy_streaming.batch import compare
from energy_streaming.config import Settings
from energy_streaming.pipeline import session
from energy_streaming.storage import write_json_atomic
from pathlib import Path

settings = Settings.from_env()
spark = session(settings)
try:
    result = compare(spark, settings)
    write_json_atomic(Path(settings.reports) / settings.run_id / "comparison.json", result)
    print(json.dumps(result, indent=2))
    print(f"Fenêtres attendues : {result['expected_windows']}, stockées : {result['stored_windows']}, "
          f"écarts : {result['mismatched_windows']}")
    if result["mismatched_windows"]:
        raise SystemExit(1)
finally:
    spark.stop()
