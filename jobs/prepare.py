"""Spark quality inspection of the full UCI source in HDFS; no pandas."""
import argparse
from pyspark.sql import functions as F, types as T
from energy_streaming.config import Settings
from energy_streaming.pipeline import session
from energy_streaming.source import COLUMNS

parser = argparse.ArgumentParser()
parser.add_argument("--input", default="hdfs://namenode:8020/energy/raw/household_power_consumption.txt")
args = parser.parse_args()
settings = Settings.from_env()
spark = session(settings)
try:
    schema = T.StructType([T.StructField(c, T.StringType()) for c in COLUMNS])
    raw = spark.read.schema(schema).option("header", True).option("sep", ";").csv(args.input)
    typed = raw.withColumn("event_time", F.try_to_timestamp(F.concat_ws(" ", "Date", "Time"), F.lit("dd/MM/yyyy HH:mm:ss"))).withColumn("power_kw", F.expr("try_cast(Global_active_power as double)"))
    typed = typed.withColumn("rejection_reason", F.when(F.col("event_time").isNull(), "invalid_timestamp").when(F.col("power_kw").isNull(), "missing_or_non_numeric_active_power").when(F.isnan("power_kw") | (F.abs("power_kw") >= F.lit(float("inf"))), "non_finite_active_power").when(F.col("power_kw") < 0, "negative_active_power"))
    typed.groupBy("rejection_reason").count().show(truncate=False)
    typed.explain(mode="formatted")
    typed.filter(F.col("rejection_reason").isNotNull()).write.mode("overwrite").parquet(settings.path("source-quality/rejected"))
    typed.filter(F.col("rejection_reason").isNull()).withColumn("event_date", F.to_date("event_time")).write.mode("overwrite").partitionBy("event_date").parquet(settings.path("source-quality/clean"))
finally:
    spark.stop()
