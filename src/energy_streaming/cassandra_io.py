"""Query-driven Cassandra model. All writes use deterministic primary keys."""
from __future__ import annotations

import time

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
    from cassandra.cluster import Cluster
    cluster = Cluster(settings.cassandra_hosts.split(","))
    try:
        return cluster, cluster.connect()
    except Exception:
        cluster.shutdown()
        raise


def initialise(settings):
    cluster, session = connect(settings)
    try:
        # Avoid unnecessary DDL on restart. Set up and verify the schema before
        # testing ordinary writes with a replica deliberately unavailable.
        keyspace = cluster.metadata.keyspaces.get(settings.keyspace)
        if keyspace is None:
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
    from cassandra import ConsistencyLevel
    from cassandra.cluster import Cluster
    cluster = Cluster(options["hosts"].split(","))
    columns = MEASUREMENT_COLUMNS if kind == "measurements" else WINDOW_COLUMNS
    count, latencies = 0, []
    try:
        session = cluster.connect(options["keyspace"])
        statement = session.prepare(f"INSERT INTO {kind}_by_day ({', '.join(columns)}) VALUES ({', '.join(['?'] * len(columns))})")
        statement.consistency_level = getattr(ConsistencyLevel, options["consistency"])
        for row in rows:
            data = row.asDict()
            if kind == "measurements":
                data["day"] = data["event_date"]
            session.execute(statement, [data[key] for key in columns])
            if kind == "measurements" and len(latencies) < 100:
                latencies.append(max(0.0, time.time() * 1000 - data["emitted_at_ms"]))
            count += 1
        yield {"rows_written": count, "ack_latencies_ms": latencies}
    finally:
        cluster.shutdown()


def write_frame(frame, settings, kind):
    options = {"hosts": settings.cassandra_hosts, "keyspace": settings.keyspace, "consistency": settings.consistency}
    # Exactly one summary per configured partition: this collect never brings
    # measurement/window datasets back to the driver.
    summaries = frame.repartition(settings.partitions).rdd.mapPartitions(lambda rows: write_partition(rows, options, kind)).collect()
    return {
        "rows_written": sum(summary["rows_written"] for summary in summaries),
        "ack_latencies_ms": [latency for summary in summaries for latency in summary["ack_latencies_ms"]],
        "latency_sampling": "first 100 successful measurement writes per partition per micro-batch",
        "consistency": settings.consistency,
    }


def query(settings, sensor, day, kind="measurements", limit=10):
    """Read measurements, recent windows or alerts for one sensor/day."""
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
