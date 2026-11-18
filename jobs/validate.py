"""After a drained replay, run reference, quality and comparison in one Spark session."""
import json
from pathlib import Path
from energy_streaming.batch import reference, quality_report, compare
from energy_streaming.config import Settings
from energy_streaming.pipeline import session
from energy_streaming.storage import write_json_atomic

settings = Settings.from_env()
spark = session(settings)
try:
    reference(spark, settings)
    quality = quality_report(spark, settings)
    result = compare(spark, settings)
    destination = Path(settings.reports) / settings.run_id
    write_json_atomic(destination / "quality.json", quality)
    write_json_atomic(destination / "comparison.json", result)
    print(json.dumps({"quality": quality, "comparison": result}, indent=2))
    if result["mismatched_windows"]:
        raise SystemExit(1)
finally:
    spark.stop()
