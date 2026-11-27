"""Indicateurs du sujet 09, calculés à partir de ce qui a été mesuré, jamais estimé.

- Débit : processedRowsPerSecond de chaque micro-lot actif, par requête.
- Délai de bout en bout p95 : émission par le producteur -> acquittement Cassandra ;
  rien n'est publié sous 100 observations.
- Retards écartés par la watermark et doublons supprimés, comptés par opérateur.

    python -m energy_streaming.cli metrics
"""
from __future__ import annotations
import json
import math
from pathlib import Path


def percentile(values, fraction=0.95):
    """Centile par rang le plus proche : une valeur réellement observée."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(fraction * len(ordered)) - 1)]


def summarise(directory):
    """Résumer les rapports d'un run : progression des requêtes et délais d'écriture."""
    base = Path(directory)
    progress = [json.loads(p.read_text()) for p in sorted((base / "progress").glob("*/*.json"))]
    writes = [json.loads(p.read_text()) for p in sorted((base / "measurements").glob("*.json"))]
    latency = [sample for row in writes for sample in row.get("ack_latencies_ms", [])]
    dropped = sum(op.get("numRowsDroppedByWatermark", 0) for row in progress for op in row.get("stateOperators", []))
    duplicates = sum(op.get("customMetrics", {}).get("numDroppedDuplicateRows", 0) for row in progress for op in row.get("stateOperators", []))
    active = [p for p in progress if p.get("numInputRows", 0)]
    return {
        "progress_batches": len(progress), "late_rows_dropped_by_state_operators": dropped,
        "duplicate_rows_dropped": duplicates, "measurement_latency_observations": len(latency),
        "measurement_ack_p95_ms": percentile(latency) if len(latency) >= 100 else None,
        "p95_requirement_met": len(latency) >= 100,
        "latency_endpoint": "producer emission to successful Cassandra measurement-write acknowledgement",
        "sampling": "first 100 successful writes per partition per micro-batch; retry latency may include downtime",
        "processed_rows_per_second_by_query": {name: [p.get("processedRowsPerSecond", 0) for p in active if p.get("name") == name] for name in {p.get("name") for p in active}},
        "note": "Watermark drop counts are operator counts, not necessarily unique event IDs. Use HDFS quality outputs to reconcile records.",
    }
