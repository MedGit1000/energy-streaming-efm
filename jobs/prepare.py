"""Profiler la qualité du fichier UCI complet (2 millions de lignes) dans HDFS.

- Lecture répartie : environ une partition par bloc HDFS de 16 Mo.
- Règle de rejet écrite : chaque ligne rejetée garde sa raison, à part des lignes propres.
- Parquet partitionné par jour ; le plan physique est affiché (explain). Pas de pandas.

    spark-submit /workspace/jobs/prepare.py
"""
import argparse
import time
from pyspark.sql import functions as F, types as T
from energy_streaming.config import Settings
from energy_streaming.pipeline import session
from energy_streaming.source import COLUMNS, SOURCE_TIMESTAMP_FORMAT

parser = argparse.ArgumentParser()
parser.add_argument("--input", default="hdfs://namenode:8020/energy/raw/household_power_consumption.txt")
args = parser.parse_args()
settings = Settings.from_env()
spark = session(settings)
debut = time.time()
try:
    schema = T.StructType([T.StructField(c, T.StringType()) for c in COLUMNS])
    raw = spark.read.schema(schema).option("header", True).option("sep", ";").csv(args.input)
    print("Partitions lues :", raw.rdd.getNumPartitions(), "(environ une par bloc HDFS de 16 Mo)", flush=True)
    typed = raw.withColumn("event_time", F.try_to_timestamp(F.concat_ws(" ", "Date", "Time"), F.lit(SOURCE_TIMESTAMP_FORMAT))).withColumn("power_kw", F.expr("try_cast(Global_active_power as double)"))
    typed = typed.withColumn("rejection_reason", F.when(F.col("event_time").isNull(), "invalid_timestamp").when(F.col("power_kw").isNull(), "missing_or_non_numeric_active_power").when(F.isnan("power_kw") | (F.abs("power_kw") >= F.lit(float("inf"))), "non_finite_active_power").when(F.col("power_kw") < 0, "negative_active_power"))
    typed.groupBy("rejection_reason").count().show(truncate=False)
    typed.explain(mode="formatted")
    typed.filter(F.col("rejection_reason").isNotNull()).write.mode("overwrite").parquet(settings.path("source-quality/rejected"))
    # Écriture rejouable : overwrite remplace le résultat précédent au lieu de l'ajouter.
    typed.filter(F.col("rejection_reason").isNull()).withColumn("event_date", F.to_date("event_time")).write.mode("overwrite").partitionBy("event_date").parquet(settings.path("source-quality/clean"))
    print(f"Durée totale : {time.time() - debut:.1f} s")
finally:
    spark.stop()
