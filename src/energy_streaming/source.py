"""Acquisition and replay envelopes; dataset transformations belong to Spark."""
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


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def acquire(destination, manifest_path, max_seconds=120):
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
        # Extract exactly the expected member; never trust arbitrary archive paths.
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
    identity = f"{source_sha256}:{sensor_id}:{source_line}"
    return {
        "event_id": hashlib.sha256(identity.encode()).hexdigest(), "sensor_id": sensor_id,
        "source_sha256": source_sha256, "source_line": source_line,
        "emitted_at_ms": int(time.time() * 1000) if emitted_at_ms is None else emitted_at_ms,
        "measurement": dict(row),
    }


def messages(path, count=10000, start=0, sensor_id="house01", duplicate_every=0, delay_every=0, delay_rows=3, spike_line=0, spike_kw=9.0):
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
    from kafka import KafkaProducer
    if rate <= 0:
        raise ValueError("Replay rate must be positive")
    producer = KafkaProducer(
        bootstrap_servers=settings.brokers.split(","), acks="all", enable_idempotence=True,
        value_serializer=lambda value: json.dumps(value).encode(), key_serializer=lambda value: value.encode(),
    )
    sent, begin = 0, time.monotonic()
    try:
        for item in messages(path, count=count, start=start, **injections):
            item["emitted_at_ms"] = int(time.time() * 1000)
            # Stable event-ID key balances the single household across topic partitions.
            # Ordering is only partition-local; event-time windows handle arrival order.
            producer.send(settings.topic, key=item["event_id"], value=item).get(timeout=60)
            sent += 1
            time.sleep(max(0, begin + sent / rate - time.monotonic()))
        producer.flush()
    finally:
        producer.close()
    return {"messages_sent": sent, "elapsed_seconds": time.monotonic() - begin, "requested_rate": rate, "source_sha256": sha256_file(path)}
