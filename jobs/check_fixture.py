"""Vérifier la fixture synthétique par les trois vraies requêtes Cassandra.

Résultat connu à l'avance : 5 mesures, 9 fenêtres, 1 alerte, moyenne 2 kW à 10 h.

    python /workspace/jobs/check_fixture.py
"""
from datetime import date, datetime, timezone
from pathlib import Path
from energy_streaming.cassandra_io import query
from energy_streaming.config import Settings
from energy_streaming.storage import write_json_atomic
settings = Settings.from_env()
measurements = query(settings, 'house01', date(2007, 1, 1), 'measurements')
windows = query(settings, 'house01', date(2007, 1, 1), 'recent', 10)
alerts = query(settings, 'house01', date(2007, 1, 1), 'alerts')
whole = next(row for row in windows if row['window_start'].hour == 10 and row['window_start'].minute == 0)
assert len(measurements) == 5
assert len(windows) == 9
assert whole['sample_count'] == 5 and abs(whole['mean_kw'] - 2) < 1e-9
assert len(alerts) == 1
result = {'fixture': 'synthetic', 'measurements': len(measurements), 'windows': len(windows),
          'alerts': len(alerts), 'whole_window_mean_kw': whole['mean_kw'],
          'active_spark_workers': 1, 'active_cassandra_nodes': 1,
          'scope': 'development integration; not full course topology or throughput acceptance'}
write_json_atomic(Path(settings.reports) / settings.run_id / 'fixture-check.json', result)
write_json_atomic(Path(settings.reports) / settings.run_id / 'query-results.json', {
    'origin': 'cassandra', 'captured_at_utc': datetime.now(timezone.utc).isoformat(),
    'sensor_id': 'house01', 'day': '2007-01-01',
    'measurements': measurements, 'windows': windows, 'alerts': alerts,
})
print(result)
