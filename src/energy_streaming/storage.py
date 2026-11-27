"""Écrire dans HDFS sans jamais réécrire ce qu'un lecteur a déjà vu.

- Publication atomique : chaque micro-lot est écrit dans un dossier caché, puis
  renommé en accepted/batch-<numéro>/ ; un renommage HDFS est atomique côté NameNode.
- Un micro-lot rejoué retrouve son dossier et ne le réécrit pas.
- Contrat du run : les réglages qui changent les résultats sont notés à côté des
  checkpoints ; une reprise avec d'autres réglages est refusée.

Utilisé par le flux :

    spark-submit /workspace/jobs/stream.py
"""
from __future__ import annotations

import json
import uuid


def filesystem(spark, path):
    """Le client HDFS de la session Spark (pas de second client à configurer)."""
    target = spark._jvm.org.apache.hadoop.fs.Path(path)
    return target.getFileSystem(spark._jsc.hadoopConfiguration()), target


def ensure_contract(spark, settings):
    """Créer ou vérifier le contrat du run, à côté de ses checkpoints."""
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
    """Publier un micro-lot une seule fois, par renommage atomique."""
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
        # Parquet partitionné par jour : une requête sur une date ne lit qu'un dossier.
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
    """Écrire un rapport JSON local d'un coup (fichier temporaire puis renommage)."""
    from pathlib import Path
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_suffix(target.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, default=str) + "\n")
    temporary.replace(target)
