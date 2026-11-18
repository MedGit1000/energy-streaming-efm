"""Three understandable queries, one stateful operation per query.

Kafka -> audited deliveries -> deduplicated accepted Parquet -> window updates.
The middle query also writes measurement history; the final query writes windows.
"""
from __future__ import annotations

from pathlib import Path
import json
import time

from . import cassandra_io
from .storage import ensure_contract, filesystem, publish_batch, write_json_atomic
from .transforms import accepted_columns, kafka_schema, normalise, windows


def session(settings, test=False):
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("energy-" + settings.run_id).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", str(settings.partitions))
    if not test:
        if not spark.sparkContext.master.startswith("spark://"):
            raise RuntimeError("Submission runs require the supplied Spark cluster, not local mode")
        if not settings.root.startswith("hdfs://"):
            raise RuntimeError("Production data and checkpoints must live in HDFS")
    return spark


def progress_listener(settings):
    from pyspark.sql.streaming import StreamingQueryListener
    class Progress(StreamingQueryListener):
        def onQueryStarted(self, event):
            pass
        def onQueryIdle(self, event):
            pass
        def onQueryTerminated(self, event):
            pass
        def onQueryProgress(self, event):
            value = json.loads(event.progress.json)
            destination = Path(settings.reports) / settings.run_id / "progress" / value["name"]
            write_json_atomic(destination / f"{value['batchId']:020d}.json", value)
    return Progress()


def start(spark, settings, test_input=None, measurement_sink=None, window_sink=None):
    from pyspark.sql import functions as F
    ensure_contract(spark, settings)
    measurement_sink = measurement_sink or (lambda df, batch_id: cassandra_io.write_frame(df, settings, "measurements"))
    window_sink = window_sink or (lambda df, batch_id: cassandra_io.write_frame(df, settings, "windows"))
    listener = progress_listener(settings)
    spark.streams.addListener(listener)
    if test_input is not None:
        source = spark.readStream.schema(kafka_schema()).json(test_input)
    else:
        source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", settings.brokers)
                  .option("subscribe", settings.topic).option("startingOffsets", "earliest")
                  .option("maxOffsetsPerTrigger", settings.max_offsets).option("failOnDataLoss", "true").load())
    audited = normalise(source, settings.run_id)
    audited_schema = audited.schema
    audit_query = (audited.writeStream.format("parquet").outputMode("append")
                   .option("path", settings.path("deliveries"))
                   .option("checkpointLocation", settings.path("checkpoints/audit"))
                   .queryName("audit").trigger(processingTime=f"{settings.trigger_seconds} seconds").start())
    running = [audit_query]
    try:
        delivered = spark.readStream.schema(audited_schema).parquet(settings.path("deliveries"))
        valid = delivered.filter(F.col("rejection_reason").isNull()).select(*accepted_columns())
        deduplicated = valid.withWatermark("event_time", f"{settings.watermark_minutes} minutes").dropDuplicates(["event_id", "event_time"])
        accepted_schema = deduplicated.schema

        def accept_batch(frame, batch_id):
            frame.persist()
            try:
                if frame.isEmpty():
                    return
                publish_batch(spark, frame, settings.path("accepted"), batch_id)
                summary = measurement_sink(frame, batch_id)
                if summary is not None:
                    write_json_atomic(Path(settings.reports) / settings.run_id / "measurements" / f"{batch_id:020d}.json", summary)
            finally:
                frame.unpersist()

        accept_query = (deduplicated.writeStream.foreachBatch(accept_batch).outputMode("append")
                        .option("checkpointLocation", settings.path("checkpoints/accept"))
                        .queryName("accept").trigger(processingTime=f"{settings.trigger_seconds} seconds").start())
        running.append(accept_query)
        fs, target = filesystem(spark, settings.path("accepted"))
        fs.mkdirs(target)
        accepted = (spark.readStream.schema(accepted_schema).option("recursiveFileLookup", "true")
                    .parquet(settings.path("accepted")).withColumn("event_date", F.to_date("event_time")))
        aggregates = windows(accepted.withWatermark("event_time", f"{settings.watermark_minutes} minutes"), settings)

        def aggregate_batch(frame, batch_id):
            frame.persist()
            try:
                if frame.isEmpty():
                    return
                summary = window_sink(frame, batch_id)
                if summary is not None:
                    write_json_atomic(Path(settings.reports) / settings.run_id / "windows" / f"{batch_id:020d}.json", summary)
            finally:
                frame.unpersist()

        window_query = (aggregates.writeStream.foreachBatch(aggregate_batch).outputMode("update")
                        .option("checkpointLocation", settings.path("checkpoints/windows"))
                        .queryName("windows").trigger(processingTime=f"{settings.trigger_seconds} seconds").start())
        running.append(window_query)
        return RunningPipeline(spark, running, listener)
    except Exception:
        for query in reversed(running):
            query.stop()
        spark.streams.removeListener(listener)
        raise


class RunningPipeline:
    def __init__(self, spark, queries, listener):
        self.spark, self.queries, self.listener = spark, queries, listener

    def drain(self):
        # Stages are drained in dependency order. Does not fabricate future events
        # or pretend that end-of-replay advances the event-time watermark.
        for query in self.queries:
            query.processAllAvailable()

    def stop(self):
        for query in reversed(self.queries):
            query.stop()
        self.spark.streams.removeListener(self.listener)

    def await_termination(self):
        try:
            self.spark.streams.awaitAnyTermination()
        finally:
            self.stop()
