"""Shared Spark expressions: explicit schema, rejection reasons and window arithmetic."""
from __future__ import annotations


def kafka_schema():
    from pyspark.sql import types as T
    return T.StructType([
        T.StructField("value", T.StringType()), T.StructField("topic", T.StringType()),
        T.StructField("partition", T.IntegerType()), T.StructField("offset", T.LongType()),
        T.StructField("timestamp", T.TimestampType()),
    ])


def payload_schema():
    from pyspark.sql import types as T
    from .source import COLUMNS
    return T.StructType([
        T.StructField("event_id", T.StringType()), T.StructField("sensor_id", T.StringType()),
        T.StructField("source_sha256", T.StringType()), T.StructField("source_line", T.LongType()),
        T.StructField("emitted_at_ms", T.LongType()), T.StructField("injection", T.StringType()),
        T.StructField("measurement", T.StructType([T.StructField(key, T.StringType()) for key in COLUMNS])),
    ])


def normalise(deliveries, run_id):
    from pyspark.sql import functions as F
    data = deliveries.select(
        F.col("value").cast("string").alias("raw_payload"), "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_timestamp"),
    ).withColumn("payload", F.from_json("raw_payload", payload_schema()))
    data = data.select(
        "raw_payload", "topic", "partition", "offset", "kafka_timestamp", "payload.*",
    ).withColumn("run_id", F.lit(run_id))
    data = data.withColumn("event_time", F.try_to_timestamp(
        F.concat_ws(" ", F.col("measurement.Date"), F.col("measurement.Time")), F.lit("dd/MM/yyyy HH:mm:ss")
    )).withColumn("power_kw", F.expr("try_cast(measurement.Global_active_power as double)"))
    missing_id = F.col("event_id").isNull() | (F.length("event_id") != 64)
    data = data.withColumn("rejection_reason",
        F.when(missing_id, F.lit("invalid_envelope_or_id"))
         .when(F.col("sensor_id").isNull() | (F.length("sensor_id") == 0), F.lit("missing_sensor"))
         .when(F.col("source_line").isNull() | (F.col("source_line") <= 0) | F.col("source_sha256").isNull(), F.lit("missing_provenance"))
         .when(F.col("emitted_at_ms").isNull() | (F.col("emitted_at_ms") <= 0), F.lit("invalid_emission_time"))
         .when(F.col("event_time").isNull(), F.lit("invalid_measurement_timestamp"))
         .when(F.col("power_kw").isNull(), F.lit("missing_or_non_numeric_active_power"))
         .when(F.isnan("power_kw") | (F.abs("power_kw") >= F.lit(float("inf"))), F.lit("non_finite_active_power"))
         .when(F.col("power_kw") < 0, F.lit("negative_active_power"))
         .otherwise(F.lit(None).cast("string")))
    return data.withColumn("event_date", F.to_date("event_time"))


def accepted_columns():
    return ["run_id", "event_id", "sensor_id", "event_time", "event_date", "power_kw", "source_sha256", "source_line", "emitted_at_ms", "injection"]


def windows(data, settings):
    from pyspark.sql import functions as F
    aggregated = data.groupBy(
        "run_id", "sensor_id", F.window("event_time", f"{settings.window_minutes} minutes", f"{settings.slide_minutes} minutes")
    ).agg(
        F.count("*").alias("sample_count"), F.sum("power_kw").alias("sum_kw"),
        F.min("power_kw").alias("min_kw"), F.max("power_kw").alias("max_kw"),
        F.max("emitted_at_ms").alias("latest_emitted_at_ms"),
    )
    return aggregated.select(
        "run_id", "sensor_id", F.to_date("window.start").alias("day"),
        F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
        "sample_count", "sum_kw", "min_kw", "max_kw", "latest_emitted_at_ms",
        (F.col("sum_kw") / F.col("sample_count")).alias("mean_kw"),
    ).withColumn("threshold_kw", F.lit(settings.threshold_kw)).withColumn(
        "is_alert", (F.col("sample_count") >= settings.min_samples) & (F.col("mean_kw") > settings.threshold_kw)
    )
