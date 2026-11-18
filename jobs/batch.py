"""spark-submit jobs/batch.py: reference + quality on the accepted replay scope."""
import json
from energy_streaming.batch import quality_report, reference
from energy_streaming.config import Settings
from energy_streaming.pipeline import session

settings = Settings.from_env()
spark = session(settings)
try:
    reference(spark, settings)
    print(json.dumps(quality_report(spark, settings), indent=2))
finally:
    spark.stop()
