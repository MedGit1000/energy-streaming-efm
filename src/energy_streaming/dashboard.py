"""Local, read-only dashboard for experiment reports and Cassandra queries."""
from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import subprocess
import threading
from urllib.parse import parse_qs, urlparse

from .metrics import summarise
from .storage import write_json_atomic

NAME = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,62}")
# A directory is an experiment only if the engine wrote at least one of these.
REPORTS = {
    "quality": "quality.json", "comparison": "comparison.json", "fixture": "fixture-check.json",
    "queries": "query-results.json", "plan": "producer-plan.json",
}
QUERY_SCRIPT = """
import json, sys
from datetime import date
from energy_streaming.cassandra_io import available_days, query
from energy_streaming.config import Settings
settings = Settings.from_env()
sensor, day = sys.argv[1], date.fromisoformat(sys.argv[2])
result = {
    'measurements': query(settings, sensor, day, 'measurements'),
    'windows': query(settings, sensor, day, 'recent', 1000),
    'alerts': query(settings, sensor, day, 'alerts'),
}
if not result['measurements'] and not result['windows']:
    result['available'] = available_days(settings)
print(json.dumps(result, default=str))
"""


def run_directory(project, run_id):
    if not NAME.fullmatch(run_id):
        raise ValueError("Identifiant d’expérience invalide.")
    reports = (Path(project) / "reports").resolve()
    directory = (reports / run_id).resolve()
    if directory.parent != reports or not directory.is_dir():
        raise FileNotFoundError("Cette expérience n’a pas encore de rapports.")
    return directory


def read_report(path):
    if not path.is_file():
        return None
    if path.stat().st_size > 2 * 1024 * 1024:
        raise ValueError("Rapport trop volumineux pour le tableau de bord.")
    value = json.loads(path.read_text())
    if not isinstance(value, dict):
        raise ValueError("Format de rapport invalide.")
    return value


def has_reports(directory):
    return any((directory / filename).is_file() for filename in REPORTS.values())


def safe_report(path):
    try:
        return read_report(path)
    except (OSError, ValueError):
        return None


def list_runs(project):
    reports = Path(project) / "reports"
    runs = []
    if reports.is_dir():
        for path in reports.iterdir():
            if path.is_dir() and not path.is_symlink() and NAME.fullmatch(path.name) and has_reports(path):
                plan = safe_report(path / "producer-plan.json") or {}
                count = plan.get("count")
                runs.append({"run_id": path.name, "modified_at": path.stat().st_mtime,
                             "count": count if isinstance(count, int) else None})
    return sorted(runs, key=lambda run: run["modified_at"], reverse=True)[:100]


def producer_summary(directory):
    sent = [safe_report(path) for path in sorted(directory.glob("producer-*.json")) if path.name != "producer-plan.json"]
    sent = [row for row in sent if row and isinstance(row.get("messages_sent"), int)]
    if not sent:
        return None
    rates = {row.get("requested_rate") for row in sent if isinstance(row.get("requested_rate"), (int, float))}
    return {"messages_sent": sum(row["messages_sent"] for row in sent), "runs": len(sent),
            "requested_rate": rates.pop() if len(rates) == 1 else None,
            "elapsed_seconds": sum(row.get("elapsed_seconds") or 0 for row in sent)}


def latest_calibration(project):
    """Threshold calibration lives in its own reports folder; the newest one explains 4.31 kW."""
    found = [path for path in (Path(project) / "reports").glob("*/calibration.json")
             if not path.parent.is_symlink() and NAME.fullmatch(path.parent.name)]
    for path in sorted(found, key=lambda item: item.stat().st_mtime, reverse=True):
        value = safe_report(path)
        if value:
            return value
    return None


def load_run(project, run_id):
    directory = run_directory(project, run_id)
    if not has_reports(directory):
        raise FileNotFoundError("Ce dossier ne contient aucun rapport d’expérience.")
    result = {"run_id": run_id, "warnings": []}
    for name, filename in REPORTS.items():
        try:
            result[name] = read_report(directory / filename)
        except (OSError, ValueError):
            result[name] = None
            result["warnings"].append(f"Le rapport {filename} n’est pas lisible.")
    result["producer"] = producer_summary(directory)
    result["calibration"] = latest_calibration(project)
    try:
        result["metrics"] = summarise(directory)
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        result["metrics"] = None
        result["warnings"].append("Les mesures de suivi ne sont pas disponibles.")
    return result


def query_day(project, run_id, sensor, day):
    directory = run_directory(project, run_id)
    if not isinstance(sensor, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,63}", sensor):
        raise ValueError("Identifiant de capteur invalide.")
    day = date.fromisoformat(day).isoformat()
    # Arguments stay separate: no user input is evaluated by a shell.
    command = [
        "docker", "compose", "exec", "-T", "-e", f"ENERGY_RUN_ID={run_id}",
        "-e", "ENERGY_CASSANDRA_HOSTS=cassandra1", "jupyter", "python", "-c",
        QUERY_SCRIPT, sensor, day,
    ]
    process = subprocess.run(command, cwd=project, capture_output=True, text=True, timeout=25, check=True)
    result = json.loads(process.stdout)
    if not isinstance(result, dict) or not all(isinstance(result.get(key), list) for key in ("measurements", "windows", "alerts")):
        raise ValueError("Réponse Cassandra invalide.")
    result.update({"sensor_id": sensor, "day": day, "origin": "cassandra",
                   "captured_at_utc": datetime.now(timezone.utc).isoformat()})
    write_json_atomic(directory / "query-results.json", result)
    return result


class DashboardHandler(BaseHTTPRequestHandler):
    def __init__(self, *args, project, query_lock, **kwargs):
        self.project, self.query_lock = project, query_lock
        super().__init__(*args, **kwargs)

    def send_body(self, body, content_type, status=200):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def send_json(self, value, status=200):
        self.send_body(json.dumps(value, default=str).encode(), "application/json; charset=utf-8", status)

    def is_local_request(self):
        host = self.headers.get("Host", "")
        allowed = {f"127.0.0.1:{self.server.server_port}", f"localhost:{self.server.server_port}"}
        return host in allowed and self.headers.get("Origin", f"http://{host}") == f"http://{host}"

    def do_GET(self):
        if not self.is_local_request():
            self.send_json({"error": "Utilisez l’adresse locale du tableau de bord."}, 403)
            return
        url = urlparse(self.path)
        files = {
            "/": ("web/index.html", "text/html"),
            "/app.js": ("web/app.js", "text/javascript"),
            "/styles.css": ("web/styles.css", "text/css"),
            "/guide.html": ("docs/guide.html", "text/html"),
            "/evidence/mac-smoke-2026-11-18.json": ("docs/evidence/mac-smoke-2026-11-18.json", "application/json"),
        }
        try:
            if url.path == "/api/runs":
                self.send_json({"runs": list_runs(self.project)})
            elif url.path == "/api/run":
                run_id = parse_qs(url.query).get("run_id", [""])[0]
                self.send_json(load_run(self.project, run_id))
            elif url.path in files:
                filename, mime = files[url.path]
                self.send_body((self.project / filename).read_bytes(), mime + "; charset=utf-8")
            else:
                self.send_json({"error": "Page introuvable."}, 404)
        except ValueError as error:
            self.send_json({"error": str(error)}, 400)
        except FileNotFoundError as error:
            message = error.args[0] if len(error.args) == 1 else "Résultat introuvable."
            self.send_json({"error": message}, 404)
        except OSError:
            self.send_json({"error": "Les fichiers ne sont pas accessibles."}, 500)

    def do_POST(self):
        if urlparse(self.path).path != "/api/query":
            self.send_json({"error": "Action introuvable."}, 404)
            return
        if not self.is_local_request():
            self.send_json({"error": "Ouvrez le tableau de bord depuis son adresse locale."}, 403)
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 4096:
                raise ValueError("Requête invalide.")
            payload = json.loads(self.rfile.read(size))
            if not isinstance(payload, dict) or not all(isinstance(payload.get(key), str) for key in ("run_id", "sensor", "day")):
                raise ValueError("Choisissez une expérience, un capteur et une date.")
            if not self.query_lock.acquire(blocking=False):
                self.send_json({"error": "Une lecture Cassandra est déjà en cours."}, 409)
                return
            try:
                result = query_day(self.project, payload["run_id"], payload["sensor"], payload["day"])
            finally:
                self.query_lock.release()
            self.send_json(result)
        except FileNotFoundError:
            self.send_json({"error": "L’expérience ou Docker n’est pas accessible."}, 503)
        except (ValueError, TypeError):
            self.send_json({"error": "Expérience, capteur, date ou réponse invalide."}, 400)
        except (subprocess.SubprocessError, OSError):
            self.send_json({"error": "Lecture Cassandra indisponible. Lancez make up-dev dans VS Code et réessayez. Les résultats enregistrés restent disponibles."}, 503)


def main():
    parser = argparse.ArgumentParser(description="Local energy results dashboard")
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--project", type=Path, default=Path(__file__).resolve().parents[2])
    args = parser.parse_args()
    handler = partial(DashboardHandler, project=args.project.resolve(), query_lock=threading.Lock())
    try:
        server = ThreadingHTTPServer(("127.0.0.1", args.port), handler)
    except OSError as error:
        parser.exit(1, f"Impossible de démarrer le tableau de bord : {error}\n")
    print(f"Energy dashboard: http://127.0.0.1:{server.server_port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
