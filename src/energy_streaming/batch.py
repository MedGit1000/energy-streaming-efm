"""Le calcul par lots de référence, puis sa comparaison avec Cassandra.

- Même règle que le flux, sur les mêmes mesures acceptées, mais lues d'un coup dans HDFS.
- Le plan physique est affiché (explain) : lecture Parquet, agrégat partiel, shuffle, agrégat final.
- La comparaison lit Cassandra depuis les workers, partition par partition, puis fait
  une jointure complète : une fenêtre manquante d'un côté compte comme un écart.

    spark-submit /workspace/jobs/validate.py
"""
from __future__ import annotations
from .transforms import windows


def reference(spark, settings, accepted_path=None):
    """Recalculer les fenêtres en batch et les écrire en Parquet partitionné par jour."""
    source = accepted_path or settings.path("accepted")
    accepted = spark.read.option("recursiveFileLookup", "true").parquet(source)
    unique = accepted.dropDuplicates(["event_id", "event_time"])
    result = windows(unique, settings)
    result.explain(mode="formatted")   # le plan à montrer : HashAggregate, Exchange, HashAggregate
    result.write.mode("overwrite").partitionBy("day").parquet(settings.path("reference"))
    return result


def quality_report(spark, settings):
    """Compter les rejets par raison et garder à part les mesures valides non acceptées."""
    from pyspark.sql import functions as F
    delivered = spark.read.parquet(settings.path("deliveries"))
    accepted = spark.read.option("recursiveFileLookup", "true").parquet(settings.path("accepted"))
    reasons = delivered.groupBy("rejection_reason").count()
    reasons.write.mode("overwrite").json(settings.path("quality/rejections"))
    pending = (delivered.filter(F.col("rejection_reason").isNull()).select("event_id", "event_time").distinct()
               .join(accepted.select("event_id", "event_time").distinct(), ["event_id", "event_time"], "left_anti"))
    pending.write.mode("overwrite").parquet(settings.path("quality/not_accepted"))
    return {"delivered_messages": delivered.count(), "accepted_unique": accepted.count(), "valid_unique_not_accepted": pending.count(), "note": "Run after draining/stopping ingestion; inspect progress metrics to distinguish late drops from still-pending data"}


def stored_window_rows(keys, options):
    """Exécutée sur les workers : lire chaque partition (run, capteur, jour) de Cassandra."""
    from cassandra import ConsistencyLevel
    from cassandra.cluster import Cluster
    cluster = Cluster(options["hosts"].split(","))
    session = cluster.connect(options["keyspace"])
    query = session.prepare("SELECT run_id,sensor_id,day,window_start,sample_count,sum_kw,mean_kw,is_alert FROM windows_by_day WHERE run_id=? AND sensor_id=? AND day=?")
    query.consistency_level = getattr(ConsistencyLevel, options["consistency"])
    try:
        for key in keys:
            for row in session.execute(query, (key.run_id, key.sensor_id, key.day)):
                yield (row.run_id, row.sensor_id, row.day.date(), row.window_start, row.sample_count, row.sum_kw, row.mean_kw, row.is_alert)
    finally:
        cluster.shutdown()


def compare(spark, settings, tolerance=1e-9):
    """Écart flux / batch : fenêtres attendues, stockées et différentes."""
    from pyspark.sql import functions as F, types as T
    expected = spark.read.parquet(settings.path("reference"))
    keys = expected.select("run_id", "sensor_id", "day").distinct()
    options = {"hosts": settings.cassandra_hosts, "keyspace": settings.keyspace, "consistency": settings.consistency}
    schema = T.StructType([
        T.StructField("run_id", T.StringType()), T.StructField("sensor_id", T.StringType()),
        T.StructField("day", T.DateType()), T.StructField("window_start", T.TimestampType()),
        T.StructField("sample_count", T.LongType()), T.StructField("sum_kw", T.DoubleType()),
        T.StructField("mean_kw", T.DoubleType()), T.StructField("is_alert", T.BooleanType()),
    ])
    # Une seule lecture de Cassandra, gardée en cache, sert aux écarts et au bilan.
    actual = spark.createDataFrame(keys.rdd.mapPartitions(lambda rows: stored_window_rows(rows, options)), schema).persist()
    try:
        identity = ["run_id", "sensor_id", "day", "window_start"]
        e, a = expected.alias("e"), actual.alias("a")
        joined = e.join(a, identity, "full")
        mismatch = joined.filter(
            F.col("e.sample_count").isNull() | F.col("a.sample_count").isNull() |
            (F.col("e.sample_count") != F.col("a.sample_count")) |
            (F.abs(F.col("e.sum_kw") - F.col("a.sum_kw")) > tolerance) |
            (F.abs(F.col("e.mean_kw") - F.col("a.mean_kw")) > tolerance) |
            (F.col("e.is_alert") != F.col("a.is_alert"))
        ).select(*identity, F.col("e.sample_count").alias("expected_count"), F.col("a.sample_count").alias("actual_count"), F.col("e.mean_kw").alias("expected_mean"), F.col("a.mean_kw").alias("actual_mean"))
        mismatch_path = settings.path("validation/mismatches")
        mismatch.write.mode("overwrite").parquet(mismatch_path)
        return {"expected_windows": expected.count(), "stored_windows": actual.count(), "mismatched_windows": spark.read.parquet(mismatch_path).count(), "tolerance": tolerance, "scope": "same accepted records after draining; snapshot, not a claim that all windows are final"}
    finally:
        actual.unpersist()
