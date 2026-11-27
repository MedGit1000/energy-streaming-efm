"""Calibrer le seuil d'alerte sur une semaine, puis l'évaluer sur la semaine suivante.

Le seuil est le 95e centile des moyennes de fenêtres de la première semaine, arrondi
au centième supérieur. Même calcul de fenêtres que le flux, lu dans HDFS (Parquet propre).

    spark-submit /workspace/jobs/calibrate.py \\
        --input hdfs://namenode:8020/energy/runs/<run>/source-quality/clean --baseline-start 2006-12-17
"""
import argparse
from datetime import date, timedelta
import json
import math
from pathlib import Path

from pyspark.sql import functions as F

from energy_streaming.config import Settings
from energy_streaming.pipeline import session
from energy_streaming.storage import write_json_atomic
from energy_streaming.transforms import windows


def contained_windows(frame, start, end):
    return frame.filter((F.col("window_start") >= F.lit(start).cast("timestamp")) &
                        (F.col("window_end") <= F.lit(end).cast("timestamp")))


def describe(frame, min_samples, previous, calibrated):
    eligible = F.col("sample_count") >= min_samples
    row = frame.agg(
        F.count("*").alias("windows"),
        F.count(F.when(eligible, 1)).alias("eligible_windows"),
        F.count(F.when(eligible & (F.col("mean_kw") > previous), 1)).alias("alerts_at_previous_threshold"),
        F.count(F.when(eligible & (F.col("mean_kw") > calibrated), 1)).alias("alerts_at_calibrated_threshold"),
    ).first().asDict()   # une seule ligne de compteurs revient au driver
    if not row["eligible_windows"]:
        raise ValueError("Each week must contain eligible windows")
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="HDFS path to clean output from jobs/prepare.py")
    parser.add_argument("--baseline-start", required=True, type=date.fromisoformat)
    args = parser.parse_args()

    settings = Settings.from_env()
    start = args.baseline_start
    cutoff = start + timedelta(days=7)
    end = cutoff + timedelta(days=7)
    spark = session(settings)
    try:
        readings = spark.read.parquet(args.input).filter(
            (F.col("event_date") >= F.lit(start)) & (F.col("event_date") < F.lit(end))
        ).withColumns({"run_id": F.lit(settings.run_id), "sensor_id": F.lit("house01"),
                       "emitted_at_ms": F.lit(None).cast("long")})
        computed = windows(readings, settings).select("window_start", "window_end", "sample_count", "mean_kw").persist()
        try:
            baseline = contained_windows(computed, start, cutoff)
            holdout = contained_windows(computed, cutoff, end)
            p95 = baseline.filter(F.col("sample_count") >= settings.min_samples).agg(
                F.expr("percentile(mean_kw, 0.95)")
            ).first()[0]
            if p95 is None or p95 <= 0:
                raise ValueError("The baseline must have a positive 95th percentile")
            threshold = math.ceil(p95 * 100) / 100
            result = {
                "input": args.input,
                "sensor_id": "house01",
                "window_minutes": settings.window_minutes,
                "slide_minutes": settings.slide_minutes,
                "min_samples": settings.min_samples,
                "previous_threshold_kw": settings.threshold_kw,
                "baseline_p95_kw": p95,
                "calibrated_threshold_kw": threshold,
                "baseline": {"start": start.isoformat(), "end_exclusive": cutoff.isoformat(),
                             **describe(baseline, settings.min_samples, settings.threshold_kw, threshold)},
                "holdout": {"start": cutoff.isoformat(), "end_exclusive": end.isoformat(),
                            **describe(holdout, settings.min_samples, settings.threshold_kw, threshold)},
            }
            write_json_atomic(Path(settings.reports) / settings.run_id / "calibration.json", result)
            print(json.dumps(result, indent=2))
        finally:
            computed.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
