"""Meaningful engine checks in one small Spark container (not submission validation).

spark-submit --master local[2] --driver-memory 768m tests/spark_check.py
Uses a file input shaped like Kafka and injected file sinks instead of Cassandra.
Actual Kafka/HDFS/Cassandra integration remains a separate 16 GB machine check.
"""
from dataclasses import replace
from datetime import datetime
import json
from pathlib import Path
import tempfile
import time
import unittest

from pyspark.sql import SparkSession, functions as F, Window
from energy_streaming.config import Settings
from energy_streaming.pipeline import start
from energy_streaming.source import envelope, messages
from energy_streaming.transforms import kafka_schema, normalise, windows
from energy_streaming.batch import reference


class EngineCheck(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory(prefix="energy-test-")
        cls.base = Path(cls.tmp.name)
        cls.spark = SparkSession.builder.appName("energy-core-check").config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.tmp.cleanup()

    def test_engine_faults_and_restart(self):
        spark = self.spark
        directory = self.base / "events"
        directory.mkdir()
        settings = Settings(run_id="core-check", root=str(self.base / "lake"), reports=str(self.base / "reports"), trigger_seconds=1, partitions=2)
        snapshot_dir = str(self.base / "window-updates")
        fixture = Path(__file__).parent / "fixtures/household_small.txt"
        rows = list(messages(fixture, count=5))
        file_index = 0

        def publish(items):
            nonlocal file_index
            target = directory / f"input-{file_index:04d}.json"
            target.write_text("\n".join(json.dumps({"value": json.dumps(e), "topic": "test", "partition": 0, "offset": file_index*100+i, "timestamp": "2026-11-18T10:00:00Z"}) for i, e in enumerate(items)) + "\n")
            file_index += 1

        def history_sink(frame, batch_id):
            return None

        def aggregate_sink(frame, batch_id):
            frame.withColumn("batch_number", F.lit(batch_id)).write.mode("overwrite").parquet(f"{snapshot_dir}/update-{batch_id:020d}")

        def latest_windows():
            frame = spark.read.option("recursiveFileLookup", True).parquet(snapshot_dir)
            ordering = Window.partitionBy("run_id", "sensor_id", "window_start").orderBy(F.desc("batch_number"))
            return frame.withColumn("n", F.row_number().over(ordering)).filter("n = 1").drop("n", "batch_number")

        def accepted_count():
            return spark.read.option("recursiveFileLookup", True).parquet(settings.path("accepted")).count()

        pipeline = start(spark, settings, test_input=str(directory), measurement_sink=history_sink, window_sink=aggregate_sink)
        try:
            publish(rows[:3])
            pipeline.drain()
            self.assertEqual(accepted_count(), 3)
        finally:
            pipeline.stop()
        # New data arrives while processing is stopped; repeat an already seen ID.
        publish([rows[2], *rows[3:]])
        pipeline = start(spark, settings, test_input=str(directory), measurement_sink=history_sink, window_sink=aggregate_sink)
        try:
            pipeline.drain()
            self.assertEqual(accepted_count(), 5)
            target = latest_windows().filter(F.col("window_start") == F.to_timestamp(F.lit("2007-01-01 10:00:00"))).first()
            self.assertEqual(target.sample_count, 5)
            self.assertAlmostEqual(target.mean_kw, 2.0)
            self.assertFalse(target.is_alert)
            batch = reference(spark, settings)
            expected = batch.select("window_start", "sample_count", "sum_kw", "is_alert")
            actual = latest_windows().select("window_start", "sample_count", "sum_kw", "is_alert")
            self.assertEqual(expected.exceptAll(actual).count(), 0)
            self.assertEqual(actual.exceptAll(expected).count(), 0)

            bad_missing = envelope({**rows[0]["measurement"], "Global_active_power": "?"}, "fixture", 100)
            bad_date = envelope({**rows[0]["measurement"], "Date": "not-a-date"}, "fixture", 101)
            publish([bad_missing, bad_date])
            pipeline.drain()
            self.assertEqual(accepted_count(), 5)
            audit = spark.read.parquet(settings.path("deliveries"))
            self.assertEqual(audit.filter("rejection_reason is not null").count(), 2)
            # Advance event time, then inject a uniquely identified event behind the watermark.
            future = envelope({**rows[0]["measurement"], "Time": "10:30:00"}, "fixture", 102)
            publish([future])
            pipeline.drain()
            old = envelope({**rows[0]["measurement"], "Time": "10:02:00"}, "fixture", 103)
            publish([old])
            pipeline.drain()
            self.assertEqual(accepted_count(), 6)
        finally:
            pipeline.stop()
        with self.assertRaises(ValueError):
            start(spark, replace(settings, threshold_kw=7), test_input=str(directory), measurement_sink=history_sink, window_sink=aggregate_sink)

    def test_synthetic_spike_and_invalid_numeric_truth(self):
        rows = list(messages(Path(__file__).parent / "fixtures/household_small.txt", count=5, spike_line=5, spike_kw=9))
        raw = self.spark.createDataFrame([(json.dumps(r), "test", 0, i, datetime(2026, 11, 18)) for i, r in enumerate(rows)], kafka_schema())
        parsed = normalise(raw, "spike")
        result = windows(parsed.filter("rejection_reason is null"), Settings(run_id="spike"))
        target = result.filter(F.col("window_start") == F.to_timestamp(F.lit("2007-01-01 10:00:00"))).first()
        self.assertEqual(target.sample_count, 5)
        self.assertAlmostEqual(target.mean_kw, 3.0)
        self.assertTrue(target.is_alert)
        invalid = []
        for i, value in enumerate(["NaN", "Infinity", "-1", "?"]):
            r = envelope({**rows[0]["measurement"], "Global_active_power": value}, "fixture", i+20)
            invalid.append((json.dumps(r), "test", 0, i, datetime(2026, 11, 18)))
        frame = normalise(self.spark.createDataFrame(invalid, kafka_schema()), "invalid")
        self.assertEqual(frame.filter("rejection_reason is null").count(), 0)

    def test_uci_date_variants_and_invalid_date(self):
        dates = ["16/12/2006", "1/1/2007", "10/1/2007", "1/10/2007", "01/01/2007", "29/2/2007"]
        events = [envelope({"Date": day, "Time": "10:30:00", "Global_active_power": "1.0"}, "fixture", index + 1)
                  for index, day in enumerate(dates)]
        raw = self.spark.createDataFrame([(json.dumps(event), "test", 0, index, datetime(2026, 11, 18))
                                         for index, event in enumerate(events)], kafka_schema())
        rows = normalise(raw, "dates").orderBy("offset").select("event_date", "rejection_reason").collect()
        self.assertEqual([str(row.event_date) for row in rows[:-1]],
                         ["2006-12-16", "2007-01-01", "2007-01-10", "2007-10-01", "2007-01-01"])
        self.assertTrue(all(row.rejection_reason is None for row in rows[:-1]))
        self.assertEqual(rows[-1].rejection_reason, "invalid_measurement_timestamp")


if __name__ == "__main__":
    unittest.main(verbosity=2)
