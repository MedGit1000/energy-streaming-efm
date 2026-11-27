"""Mesure NoSQL avant / après : même requête « dernières fenêtres », deux ordres de tri.

Avant : tri croissant, Cassandra lit la partition à l'envers. Après : tri décroissant
(la table du projet), les 10 dernières fenêtres sont les premières sur le disque.
Mêmes résultats vérifiés, 100 mesures par table en ordre alterné, médiane et p95.

    python /workspace/jobs/benchmark_cassandra.py --sensor house01 --day 2006-12-17 --repetitions 100
"""
from __future__ import annotations

import argparse
from datetime import date
import json
from pathlib import Path
from statistics import median
from time import perf_counter

from cassandra import ConsistencyLevel

from energy_streaming.cassandra_io import connect
from energy_streaming.config import Settings
from energy_streaming.metrics import percentile
from energy_streaming.storage import write_json_atomic


def benchmark(settings, sensor, day, repetitions):
    cluster, session = connect(settings)
    try:
        session.set_keyspace(settings.keyspace)
        session.execute("""CREATE TABLE IF NOT EXISTS windows_benchmark_asc (
            run_id text, sensor_id text, day date, window_start timestamp,
            sample_count bigint, mean_kw double, is_alert boolean,
            PRIMARY KEY ((run_id, sensor_id, day), window_start))
            WITH CLUSTERING ORDER BY (window_start ASC)""")
        consistency = getattr(ConsistencyLevel, settings.consistency)
        args = (settings.run_id, sensor, day)
        columns = "window_start, sample_count, mean_kw, is_alert"
        predicate = "WHERE run_id=? AND sensor_id=? AND day=?"
        source = session.prepare(f"SELECT {columns} FROM windows_by_day {predicate}")
        source.consistency_level = consistency
        rows = list(session.execute(source, args))
        if len(rows) < 10:
            raise ValueError("Choose a completed run, sensor and day with at least ten stored windows")

        insert = session.prepare(f"INSERT INTO windows_benchmark_asc (run_id,sensor_id,day,{columns}) VALUES (?,?,?,?,?,?,?)")
        insert.consistency_level = consistency
        for row in rows:
            session.execute(insert, (*args, *row))

        before = session.prepare(f"SELECT {columns} FROM windows_benchmark_asc {predicate} ORDER BY window_start DESC LIMIT 10")
        after = session.prepare(f"SELECT {columns} FROM windows_by_day {predicate} ORDER BY window_start DESC LIMIT 10")
        for statement in (before, after):
            statement.consistency_level = consistency
        if list(session.execute(before, args)) != list(session.execute(after, args)):
            raise ValueError("The two tables returned different recent windows")

        samples = {"ascending_reverse_scan": [], "descending_natural_scan": []}
        queries = list(zip(samples, (before, after)))
        for index in range(repetitions):
            for name, statement in queries[::1 if index % 2 == 0 else -1]:
                start = perf_counter()
                list(session.execute(statement, args))
                samples[name].append((perf_counter() - start) * 1000)

        # Les nœuds qui portent cette partition : avec RF 2 sur 2 nœuds, les deux.
        replicas = cluster.metadata.get_replicas(settings.keyspace, after.bind(args).routing_key)
        return {
            "run_id": settings.run_id, "sensor_id": sensor, "day": day.isoformat(),
            "partition_rows": len(rows), "results_equal": True, "rows_returned": 10,
            "consistency": settings.consistency, "replicas": [str(host.address) for host in replicas],
            "cache": "both queries warmed once, then measured in alternating order on one session",
            "measurements": {name: {"observations": len(values), "median_ms": median(values),
                                    "p95_ms": percentile(values), "durations_ms": values}
                             for name, values in samples.items()},
        }
    finally:
        cluster.shutdown()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sensor", default="house01")
    parser.add_argument("--day", type=date.fromisoformat, required=True)
    parser.add_argument("--repetitions", type=int, default=100)
    args = parser.parse_args()
    if args.repetitions < 100:
        parser.error("Use at least 100 observations per schema")
    settings = Settings.from_env()
    result = benchmark(settings, args.sensor, args.day, args.repetitions)
    write_json_atomic(Path(settings.reports) / settings.run_id / "nosql-benchmark.json", result)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
