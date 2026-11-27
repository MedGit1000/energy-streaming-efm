"""Commandes du projet : vérifier la machine, créer le topic, rejouer, interroger, mesurer.

Chaque commande écrit du JSON sur la sortie standard : les rapports et le tableau
de bord le relisent tel quel. Depuis l'hôte, via le conteneur Jupyter (driver) :

    docker compose exec jupyter python -m energy_streaming.cli init-topic
    docker compose exec jupyter python -m energy_streaming.cli replay \\
        --file /workspace/data/raw/household_power_consumption.txt --count 10000 --rate 100
    docker compose exec jupyter python -m energy_streaming.cli query recent --day 2006-12-16
    docker compose exec jupyter python -m energy_streaming.cli metrics
"""
from __future__ import annotations

import argparse
from datetime import date
import json
from pathlib import Path
import platform
import shutil
import subprocess
import time

from .config import Settings
from .storage import write_json_atomic


def emit(value):
    print(json.dumps(value, indent=2, default=str))


def doctor():
    """La machine a-t-elle les 16 Go demandés pour la pile complète du sujet 09 ?"""
    memory = None
    system = platform.system()
    is_wsl = system == "Linux" and "microsoft" in platform.release().lower()
    if system == "Darwin":
        result = subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True)
        if result.returncode == 0:
            memory = int(result.stdout)
    elif Path("/proc/meminfo").exists():
        row = Path("/proc/meminfo").read_text().splitlines()[0]
        memory = int(row.split()[1]) * 1024
    checks = {"python": platform.python_version(), "architecture": platform.machine(),
              "ram_gib": round(memory / 1024**3, 1) if memory else None,
              "disk_free_gib": round(shutil.disk_usage(".").free / 1024**3, 1),
              "docker_cli": bool(shutil.which("docker")), "git": bool(shutil.which("git"))}
    if is_wsl:
        checks["wsl_ram_gib"] = checks["ram_gib"]
        memory = None
        try:
            result = subprocess.run([
                "powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
                "[uint64]((Get-CimInstance Win32_PhysicalMemory | Measure-Object Capacity -Sum).Sum)",
            ], capture_output=True, text=True, timeout=10)
            if result.returncode == 0 and result.stdout.strip().isdecimal():
                memory = int(result.stdout.strip())
        except (OSError, subprocess.TimeoutExpired):
            pass
        checks["ram_gib"] = round(memory / 1024**3, 1) if memory else None
    if checks["docker_cli"]:
        result = subprocess.run(["docker", "info", "--format", "{{.MemTotal}}"], capture_output=True, text=True)
        checks["docker_running"] = result.returncode == 0
        if result.returncode == 0:
            checks["docker_ram_gib"] = round(int(result.stdout.strip()) / 1024**3, 1)
    checks["full_cluster_ram_requirement_met"] = memory is not None and memory >= 15 * 1024**3
    checks["note"] = "Use a host with at least 16 GB of RAM for the full Subject 09 validation. See docs/FULL_TEST_RUNBOOK.md."
    if is_wsl and memory is None:
        checks["note"] += " Windows host RAM could not be read from WSL. Check that powershell.exe is available."
    return checks


def main(argv=None):
    parser = argparse.ArgumentParser(prog="energy", description="Household energy project core")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("doctor")
    sub.add_parser("init-topic")
    download = sub.add_parser("download")
    download.add_argument("--directory", default="data/raw")
    download.add_argument("--manifest", default="data/manifests/uci.json")
    producer = sub.add_parser("replay")
    producer.add_argument("--file", required=True)
    producer.add_argument("--count", type=int, default=10000)
    producer.add_argument("--start", type=int, default=0)
    producer.add_argument("--rate", type=float, default=100)
    producer.add_argument("--duplicate-every", type=int, default=0)
    producer.add_argument("--delay-every", type=int, default=0)
    producer.add_argument("--delay-rows", type=int, default=3)
    producer.add_argument("--spike-line", type=int, default=0)
    producer.add_argument("--spike-kw", type=float, default=9.0)
    query_parser = sub.add_parser("query")
    query_parser.add_argument("kind", choices=["measurements", "recent", "alerts"])
    query_parser.add_argument("--sensor", default="house01")
    query_parser.add_argument("--day", type=date.fromisoformat, required=True)
    query_parser.add_argument("--limit", type=int, default=10)
    bench = sub.add_parser("benchmark-query")
    bench.add_argument("--sensor", default="house01")
    bench.add_argument("--day", type=date.fromisoformat, required=True)
    bench.add_argument("--repetitions", type=int, default=100)
    metrics = sub.add_parser("metrics")
    metrics.add_argument("--directory")
    args = parser.parse_args(argv)
    settings = Settings.from_env()
    if args.command == "doctor":
        emit(doctor())
    elif args.command == "init-topic":
        from .kafka_admin import ensure_topic
        emit(ensure_topic(settings))
    elif args.command == "download":
        from .source import acquire
        emit(acquire(args.directory, args.manifest))
    elif args.command == "replay":
        from .source import replay, sha256_file
        plan = {"source_sha256": sha256_file(args.file), "count": args.count, "start": args.start,
                "duplicate_every": args.duplicate_every, "delay_every": args.delay_every,
                "delay_rows": args.delay_rows, "spike_line": args.spike_line, "spike_kw": args.spike_kw}
        plan_path = Path(settings.reports) / settings.run_id / "producer-plan.json"
        if plan_path.exists() and json.loads(plan_path.read_text()) != plan:
            parser.error("Dataset/replay plan changed: use a new ENERGY_RUN_ID and topic")
        # Le plan de rejeu est gardé : relancer le même run doit rejouer exactement les mêmes lignes.
        write_json_atomic(plan_path, plan)
        result = replay(args.file, settings, count=args.count, start=args.start, rate=args.rate,
                        duplicate_every=args.duplicate_every, delay_every=args.delay_every,
                        delay_rows=args.delay_rows, spike_line=args.spike_line, spike_kw=args.spike_kw)
        write_json_atomic(plan_path.parent / f"producer-{int(time.time()*1000)}.json", result)
        emit(result)
    elif args.command == "query":
        from .cassandra_io import query
        emit(query(settings, args.sensor, args.day, args.kind, args.limit))
    elif args.command == "benchmark-query":
        from .cassandra_io import query
        from .metrics import percentile
        if args.repetitions < 100:
            parser.error("Use at least 100 observations for query p95")   # p95 sur >= 100 observations
        durations = []
        for _ in range(args.repetitions):
            start = time.perf_counter()
            query(settings, args.sensor, args.day, "recent", 10)
            durations.append((time.perf_counter() - start) * 1000)
        result = {"query": "recent windows, LIMIT 10", "observations": len(durations), "p95_ms": percentile(durations),
                  "median_ms": percentile(durations, .5), "cache": "not cleared; warm after first query",
                  "endpoint": "client connect + request + result materialisation; connection setup included", "durations_ms": durations}
        write_json_atomic(Path(settings.reports) / settings.run_id / "query-benchmark.json", result)
        emit(result)
    elif args.command == "metrics":
        from .metrics import summarise
        emit(summarise(args.directory or Path(settings.reports) / settings.run_id))


if __name__ == "__main__":
    main()
