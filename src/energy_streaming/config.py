"""Réglages du projet, communs au flux, au batch et aux requêtes Cassandra.

- Fenêtres de 5 minutes, glissantes toutes les minutes ; watermark de 10 minutes.
- Tout se règle par variable d'environnement ENERGY_<NOM>, par exemple :

    ENERGY_RUN_ID=essai1 ENERGY_TOPIC=energy-essai1 ENERGY_THRESHOLD_KW=4.31 \\
        spark-submit /workspace/jobs/stream.py

- L'empreinte (fingerprint) protège les checkpoints : si un réglage qui change
  les résultats change, il faut un nouveau run, pas une reprise.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json
import os
import re


@dataclass(frozen=True)
class Settings:
    run_id: str = "development"
    topic: str = "energy-measurements"
    brokers: str = "kafka1:9092,kafka2:9092,kafka3:9092"
    cassandra_hosts: str = "cassandra1,cassandra2"
    keyspace: str = "energy"
    consistency: str = "ONE"
    root: str = "hdfs://namenode:8020/energy"   # données et checkpoints dans HDFS, jamais en local
    reports: str = "/workspace/reports"
    window_minutes: int = 5
    slide_minutes: int = 1
    watermark_minutes: int = 10   # retard accepté ; au-delà, la fenêtre est fermée
    threshold_kw: float = 2.5
    min_samples: int = 3
    partitions: int = 4   # partitions du shuffle : 2 workers x 2 cœurs
    max_offsets: int = 1000
    trigger_seconds: int = 5

    def __post_init__(self):
        for name in ("run_id", "topic", "keyspace"):
            if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]{0,62}", getattr(self, name)):
                raise ValueError(f"Invalid {name}; use letters, numbers, underscores or hyphens")
        if not re.fullmatch(r"[a-z][a-z0-9_]*", self.keyspace):
            raise ValueError("Cassandra keyspace must be lowercase letters/numbers/underscores")
        for field in ("window_minutes", "slide_minutes", "watermark_minutes", "min_samples", "partitions", "max_offsets", "trigger_seconds"):
            if getattr(self, field) <= 0:
                raise ValueError(f"{field} must be positive")
        if self.slide_minutes > self.window_minutes:
            raise ValueError("Window slide must not exceed window duration")
        if self.consistency not in {"ONE", "QUORUM", "ALL"}:
            raise ValueError("Consistency must be ONE, QUORUM or ALL")
        if not 0 < self.threshold_kw < float("inf"):
            raise ValueError("Alert threshold must be positive and finite")

    @classmethod
    def from_env(cls):
        values = {}
        for field, definition in cls.__dataclass_fields__.items():
            raw = os.getenv("ENERGY_" + field.upper())
            if raw is not None:
                default = definition.default
                values[field] = type(default)(raw)
        return cls(**values)

    @property
    def run_root(self):
        return f"{self.root.rstrip('/')}/runs/{self.run_id}"

    def path(self, name):
        return f"{self.run_root}/{name}"

    @property
    def fingerprint(self):
        # Débit et dossier des rapports peuvent changer sans changer les réponses :
        # ils restent hors de l'empreinte, donc une reprise sur checkpoint reste permise.
        fields = ("run_id", "topic", "keyspace", "partitions", "window_minutes", "slide_minutes", "watermark_minutes", "threshold_kw", "min_samples")
        contract = {key: getattr(self, key) for key in fields}
        contract["schema_version"] = 2  # Accept single-digit days and months in source dates.
        return hashlib.sha256(json.dumps(contract, sort_keys=True).encode()).hexdigest()

    def as_dict(self):
        return asdict(self)
