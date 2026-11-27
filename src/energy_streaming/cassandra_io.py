"""Écrire et relire l'historique dans Cassandra, de façon rejouable.

- Modèle guidé par les requêtes : une table par question, partitionnée par
  (run, capteur, jour), triée par horodatage puis identifiant.
- Clé primaire déterministe : réécrire la même mesure ou la même fenêtre
  (capteur, jour, début de fenêtre) remplace la ligne, donc un rejeu ne crée aucun doublon.
- Deux copies de chaque partition (SimpleStrategy, RF 2) sur les deux nœuds.
- Cohérence réglable : ONE répond avec un seul nœud ; QUORUM exige les 2 copies.

    python -m energy_streaming.cli query recent --day 2006-12-16 --limit 10
"""
from __future__ import annotations

import time

# Clé de partition : (run_id, sensor_id, day), une journée d'un capteur, jamais toute la table.
# Clé de tri : event_time puis event_id pour les mesures ; window_start décroissant pour
# les fenêtres, pour que « les dernières fenêtres » soient les premières lues.
SCHEMA = [
    """CREATE TABLE IF NOT EXISTS {ks}.measurements_by_day (
    run_id text, sensor_id text, day date, event_time timestamp, event_id text,
    power_kw double, source_line bigint, source_sha256 text, emitted_at_ms bigint,
    PRIMARY KEY ((run_id, sensor_id, day), event_time, event_id))""",
    """CREATE TABLE IF NOT EXISTS {ks}.windows_by_day (
    run_id text, sensor_id text, day date, window_start timestamp, window_end timestamp,
    sample_count bigint, sum_kw double, mean_kw double, min_kw double, max_kw double,
    threshold_kw double, is_alert boolean, latest_emitted_at_ms bigint,
    PRIMARY KEY ((run_id, sensor_id, day), window_start))
    WITH CLUSTERING ORDER BY (window_start DESC)""",
]
MEASUREMENT_COLUMNS = ["run_id", "sensor_id", "day", "event_time", "event_id", "power_kw", "source_line", "source_sha256", "emitted_at_ms"]
WINDOW_COLUMNS = ["run_id", "sensor_id", "day", "window_start", "window_end", "sample_count", "sum_kw", "mean_kw", "min_kw", "max_kw", "threshold_kw", "is_alert", "latest_emitted_at_ms"]


def connect(settings):
    """Ouvrir une session ; le pilote découvre lui-même les autres nœuds."""
    from cassandra.cluster import Cluster
    cluster = Cluster(settings.cassandra_hosts.split(","))
    try:
        return cluster, cluster.connect()
    except Exception:
        cluster.shutdown()
        raise


def initialise(settings):
    """Créer le keyspace (RF 2) et les deux tables si besoin, avant de lancer Spark."""
    cluster, session = connect(settings)
    try:
        # Pas de DDL inutile à la relance : le schéma se crée une fois, avec les deux nœuds
        # présents, avant tout essai de panne d'une réplique.
        keyspace = cluster.metadata.keyspaces.get(settings.keyspace)
        if keyspace is None:
            # Deux copies de chaque partition, sur deux nœuds différents.
            session.execute(f"CREATE KEYSPACE IF NOT EXISTS {settings.keyspace} WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 2}}", timeout=60)
        replication = session.execute("SELECT replication FROM system_schema.keyspaces WHERE keyspace_name=%s", (settings.keyspace,)).one().replication
        if not replication['class'].endswith('SimpleStrategy') or replication.get('replication_factor') != '2':
            raise ValueError('Existing keyspace does not have the required SimpleStrategy RF=2')
        existing = {row.table_name for row in session.execute("SELECT table_name FROM system_schema.tables WHERE keyspace_name=%s", (settings.keyspace,))}
        for name, statement in zip(('measurements_by_day', 'windows_by_day'), SCHEMA):
            if name not in existing:
                session.execute(statement.format(ks=settings.keyspace), timeout=60)
    finally:
        cluster.shutdown()


def write_partition(rows, options, kind):
    """Exécutée sur les workers, une fois par partition : les lignes ne passent pas par le driver."""
    from cassandra import ConsistencyLevel
    from cassandra.cluster import Cluster
    cluster = Cluster(options["hosts"].split(","))
    columns = MEASUREMENT_COLUMNS if kind == "measurements" else WINDOW_COLUMNS
    count, latencies = 0, []
    try:
        session = cluster.connect(options["keyspace"])
        # INSERT préparé une fois par partition ; un INSERT Cassandra est un upsert.
        statement = session.prepare(f"INSERT INTO {kind}_by_day ({', '.join(columns)}) VALUES ({', '.join(['?'] * len(columns))})")
        statement.consistency_level = getattr(ConsistencyLevel, options["consistency"])
        for row in rows:
            data = row.asDict()
            if kind == "measurements":
                data["day"] = data["event_date"]
            session.execute(statement, [data[key] for key in columns])
            # Délai de bout en bout : de l'émission par le producteur à l'acquittement de Cassandra.
            if kind == "measurements" and len(latencies) < 100:
                latencies.append(max(0.0, time.time() * 1000 - data["emitted_at_ms"]))
            count += 1
        yield {"rows_written": count, "ack_latencies_ms": latencies}
    finally:
        cluster.shutdown()


def write_frame(frame, settings, kind):
    """Écrire un micro-lot depuis les workers et renvoyer un petit bilan au driver."""
    options = {"hosts": settings.cassandra_hosts, "keyspace": settings.keyspace, "consistency": settings.consistency}
    # collect() de 4 petits bilans, un par partition : les compteurs, pas les mesures.
    summaries = frame.repartition(settings.partitions).rdd.mapPartitions(lambda rows: write_partition(rows, options, kind)).collect()
    return {
        "rows_written": sum(summary["rows_written"] for summary in summaries),
        "ack_latencies_ms": [latency for summary in summaries for latency in summary["ack_latencies_ms"]],
        "latency_sampling": "first 100 successful measurement writes per partition per micro-batch",
        "consistency": settings.consistency,
    }


def available_days(settings, limit=20):
    """Lister les partitions (capteur, jour) du run, pour expliquer une lecture vide."""
    # ponytail: DISTINCT on the partition key scans partitions, not rows (no ALLOW FILTERING);
    # fine for one household (~1 partition per day); add a run index table if runs grow large.
    cluster, session = connect(settings)
    try:
        rows = session.execute(f"SELECT DISTINCT run_id, sensor_id, day FROM {settings.keyspace}.measurements_by_day")
        found = sorted({(row.sensor_id, str(row.day)) for row in rows if row.run_id == settings.run_id})
        return [{"sensor_id": sensor, "day": day} for sensor, day in found[:limit]]
    finally:
        cluster.shutdown()


def query(settings, sensor, day, kind="measurements", limit=10):
    """Lire les mesures, les dernières fenêtres ou les alertes d'un capteur pour un jour."""
    # Toujours la clé de partition complète : une seule partition lue, sans ALLOW FILTERING.
    from cassandra import ConsistencyLevel
    if kind == "recent" and not 1 <= limit <= 1000:
        raise ValueError("Limit must be 1..1000")
    cluster, session = connect(settings)
    table = "measurements_by_day" if kind == "measurements" else "windows_by_day"
    cql = f"SELECT * FROM {settings.keyspace}.{table} WHERE run_id = ? AND sensor_id = ? AND day = ?"
    values = [settings.run_id, sensor, day]
    if kind == "recent":
        cql += " LIMIT ?"
        values.append(limit)
    try:
        statement = session.prepare(cql)
        statement.consistency_level = getattr(ConsistencyLevel, settings.consistency)
        return [dict(row._asdict()) for row in session.execute(statement, values) if kind != "alerts" or row.is_alert]
    finally:
        cluster.shutdown()
