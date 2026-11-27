"""Télécharger la source UCI, puis la rejouer dans Kafka à débit réglable.

Chaque ligne devient un message JSON, avec trois champs ajoutés :
- event_id : un identifiant stable (empreinte du fichier, capteur, numéro de ligne),
  pour repérer les doublons, y compris ceux d'un producteur relancé ;
- emitted_at_ms : l'instant d'émission en millisecondes, pour mesurer le délai de
  bout en bout depuis le producteur, pas depuis la date historique de la mesure ;
- injection : none, duplicate, delayed ou labelled_spike, pour les expériences.

Les horodatages d'origine ne sont jamais modifiés. Les transformations du jeu de
données restent dans Spark : ici, on ne fait que lire le fichier ligne à ligne.

    python -m energy_streaming.cli replay --file /workspace/data/raw/household_power_consumption.txt \\
        --count 10000 --rate 100 --duplicate-every 50 --delay-every 40 --delay-rows 64
"""
from __future__ import annotations

import csv
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import time
import urllib.request
import zipfile

UCI_URL = "https://archive.ics.uci.edu/static/public/235/individual+household+electric+power+consumption.zip"
UCI_PAGE = "https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption"
MEMBER = "household_power_consumption.txt"
COLUMNS = ["Date", "Time", "Global_active_power", "Global_reactive_power", "Voltage", "Global_intensity", "Sub_metering_1", "Sub_metering_2", "Sub_metering_3"]
SOURCE_TIMESTAMP_FORMAT = "d/M/yyyy HH:mm:ss"


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def acquire(destination, manifest_path, max_seconds=120):
    """Télécharger l'archive UCI et écrire son manifeste (source, licence, SHA-256)."""
    destination, manifest_path = Path(destination), Path(manifest_path)
    destination.mkdir(parents=True, exist_ok=True)
    archive = destination / "household_power_consumption.zip"
    target = destination / MEMBER
    if archive.exists() and not zipfile.is_zipfile(archive):
        raise ValueError("Cached source archive is incomplete; remove that invalid archive and retry acquisition")
    if not archive.exists():
        partial = archive.with_suffix(".download")
        try:
            deadline = time.monotonic() + max_seconds
            with urllib.request.urlopen(UCI_URL, timeout=min(max_seconds, 30)) as response, open(partial, "wb") as out:
                while True:
                    if time.monotonic() > deadline:
                        raise TimeoutError("UCI transfer exceeded its time budget; retry on a faster connection")
                    block = response.read(65536)
                    if not block:
                        break
                    out.write(block)
            if not zipfile.is_zipfile(partial):
                raise ValueError("UCI response was not a complete ZIP archive")
            partial.replace(archive)
        finally:
            partial.unlink(missing_ok=True)
    with zipfile.ZipFile(archive) as zipped:
        # On extrait exactement le fichier attendu : jamais un chemin choisi par l'archive.
        with zipped.open(MEMBER) as source, open(target.with_suffix(".extracting"), "wb") as out:
            shutil.copyfileobj(source, out)
    target.with_suffix(".extracting").replace(target)
    manifest = {
        "source": UCI_PAGE, "download_url": UCI_URL, "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
        "licence": "CC BY 4.0", "attribution": "Georges Hebrail, Alice Berard, UCI Machine Learning Repository",
        "archive_sha256": sha256_file(archive), "file_sha256": sha256_file(target),
        "file": MEMBER, "bytes": target.stat().st_size, "scope": "One original household; no synthetic sensor expansion",
    }
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def envelope(row, source_sha256, source_line, sensor_id="house01", emitted_at_ms=None):
    """Emballer une ligne source : identifiant stable, provenance et instant d'émission."""
    # L'identifiant ne dépend pas de l'instant d'envoi : un message renvoyé garde le même id.
    identity = f"{source_sha256}:{sensor_id}:{source_line}"
    return {
        "event_id": hashlib.sha256(identity.encode()).hexdigest(), "sensor_id": sensor_id,
        "source_sha256": source_sha256, "source_line": source_line,
        "emitted_at_ms": int(time.time() * 1000) if emitted_at_ms is None else emitted_at_ms,
        "measurement": dict(row),
    }


def messages(path, count=10000, start=0, sensor_id="house01", duplicate_every=0, delay_every=0, delay_rows=3, spike_line=0, spike_kw=9.0):
    """Produire les messages dans l'ordre d'envoi, avec doublons, retards et pic étiquetés."""
    if count <= 0 or start < 0 or delay_rows < 1 or duplicate_every < 0 or delay_every < 0:
        raise ValueError("Invalid count, offset or injection interval")
    source_sha = sha256_file(path)
    held = []
    selected = 0
    with open(path, newline="", encoding="utf-8-sig") as source:
        reader = csv.DictReader(source, delimiter=";")
        if reader.fieldnames != COLUMNS:
            raise ValueError("Unexpected source columns; expected the UCI semicolon-separated schema")
        for index, row in enumerate(reader):
            if index < start:
                continue
            if selected >= count:
                break
            selected += 1
            item = envelope(row, source_sha, index + 1, sensor_id)
            item["injection"] = "none"
            if spike_line == index + 1:
                item["measurement"]["Global_active_power"] = str(spike_kw)
                item["injection"] = "labelled_spike"
            # Un retard garde son heure de mesure : seul l'ordre d'arrivée change.
            if delay_every and selected % delay_every == 0:
                item["injection"] = "delayed"
                held.append((selected + delay_rows, item))
            else:
                yield item
                if duplicate_every and selected % duplicate_every == 0:
                    copy = dict(item)
                    copy["injection"] = "duplicate"
                    yield copy
            due = [pair for pair in held if pair[0] <= selected]
            held = [pair for pair in held if pair[0] > selected]
            for _, delayed in due:
                yield delayed
        for _, delayed in held:
            yield delayed


def replay(path, settings, count=10000, start=0, rate=100, **injections):
    """Envoyer les messages dans le topic, au débit demandé (messages par seconde)."""
    from kafka import KafkaProducer
    if rate <= 0:
        raise ValueError("Replay rate must be positive")
    producer = KafkaProducer(
        bootstrap_servers=settings.brokers.split(","),
        acks="all",                # le message est confirmé quand ses copies sont écrites
        enable_idempotence=True,   # une nouvelle tentative réseau ne crée pas de doublon dans Kafka
        value_serializer=lambda value: json.dumps(value).encode(), key_serializer=lambda value: value.encode(),
    )
    sent, begin = 0, time.monotonic()
    try:
        for item in messages(path, count=count, start=start, **injections):
            item["emitted_at_ms"] = int(time.time() * 1000)
            # Même clé, même partition : l'ordre des mesures d'un capteur est garanti.
            producer.send(settings.topic, key=item["sensor_id"], value=item).get(timeout=60)
            sent += 1
            time.sleep(max(0, begin + sent / rate - time.monotonic()))   # débit réglable
        producer.flush()
    finally:
        producer.close()
    return {"messages_sent": sent, "elapsed_seconds": time.monotonic() - begin, "requested_rate": rate, "source_sha256": sha256_file(path)}
