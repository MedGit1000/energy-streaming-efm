"""spark-submit jobs/compare.py. Exit nonzero when a window differs."""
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
    if result["mismatched_windows"]:
        raise SystemExit(1)
finally:
    spark.stop()
