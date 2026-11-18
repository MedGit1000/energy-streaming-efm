"""HDFS immutable micro-batch publication and run-contract checks."""
from __future__ import annotations

import json
import uuid


def filesystem(spark, path):
    target = spark._jvm.org.apache.hadoop.fs.Path(path)
    return target.getFileSystem(spark._jsc.hadoopConfiguration()), target


def ensure_contract(spark, settings):
    path = settings.path("_contract.json")
    fs, target = filesystem(spark, path)
    expected = json.dumps({"fingerprint": settings.fingerprint, "settings": settings.as_dict()}, sort_keys=True)
    if fs.exists(target):
        reader = spark._jvm.java.io.BufferedReader(spark._jvm.java.io.InputStreamReader(fs.open(target), "UTF-8"))
        try:
            existing = json.loads(reader.readLine())
        finally:
            reader.close()
        if existing["fingerprint"] != settings.fingerprint:
            raise ValueError("Run contract changed: use a new ENERGY_RUN_ID; do not reuse these checkpoints")
    else:
        fs.mkdirs(target.getParent())
        out = fs.create(target, False)
        try:
            out.write(bytearray(expected.encode()))
        finally:
            out.close()


def publish_batch(spark, frame, base, batch_id):
    """Publish once by atomic rename. Replays NEVER rewrite files a reader has seen."""
    final = f"{base}/batch-{batch_id:020d}"
    fs, destination = filesystem(spark, final)
    success = spark._jvm.org.apache.hadoop.fs.Path(final + "/_SUCCESS")
    if fs.exists(destination):
        if not fs.exists(success):
            raise RuntimeError(f"Incomplete immutable batch: {final}")
        return False
    temporary = f"{base}/_staging/{uuid.uuid4().hex}"
    _, staging = filesystem(spark, temporary)
    try:
        frame.write.mode("errorifexists").partitionBy("event_date").parquet(temporary)
        fs.mkdirs(destination.getParent())
        if not fs.rename(staging, destination):
            if not fs.exists(success):
                raise RuntimeError("Atomic batch publication failed")
    finally:
        if fs.exists(staging):
            fs.delete(staging, True)
    return True


def write_json_atomic(path, value):
    from pathlib import Path
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_suffix(target.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, default=str) + "\n")
    temporary.replace(target)
