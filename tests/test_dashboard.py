"""Report boundaries and real-query execution for the local dashboard."""
import json
from pathlib import Path
from types import SimpleNamespace
import pytest

from energy_streaming.dashboard import list_runs, load_run, query_day, run_directory


def experiment(tmp_path):
    path = tmp_path / 'reports' / 'smoke-test'
    path.mkdir(parents=True)
    (path / 'producer-plan.json').write_text(json.dumps({'count': 5, 'start': 0}))
    return path


def test_dashboard_loads_reports_without_inventing_missing_measurements(tmp_path):
    path = experiment(tmp_path)
    (path / 'quality.json').write_text(json.dumps({'accepted_unique': 5}))
    (path / 'comparison.json').write_text(json.dumps({'expected_windows': 9, 'stored_windows': 9, 'mismatched_windows': 0}))
    result = load_run(tmp_path, 'smoke-test')
    assert result['quality']['accepted_unique'] == 5
    assert result['comparison']['mismatched_windows'] == 0
    assert result['queries'] is None
    assert result['fixture'] is None


def test_dashboard_keeps_valid_reports_when_one_file_is_corrupt(tmp_path):
    path = experiment(tmp_path)
    (path / 'quality.json').write_text('{broken')
    (path / 'fixture-check.json').write_text(json.dumps({'measurements': 5}))
    result = load_run(tmp_path, 'smoke-test')
    assert result['quality'] is None
    assert result['fixture']['measurements'] == 5
    assert result['warnings']


def test_dashboard_rejects_path_escape_and_external_symlink(tmp_path):
    experiment(tmp_path)
    with pytest.raises(ValueError):
        run_directory(tmp_path, '../outside')
    outside = tmp_path / 'outside'
    outside.mkdir()
    (tmp_path / 'reports' / 'escape').symlink_to(outside, target_is_directory=True)
    with pytest.raises(FileNotFoundError):
        run_directory(tmp_path, 'escape')
    assert [run['run_id'] for run in list_runs(tmp_path)] == ['smoke-test']


@pytest.mark.parametrize('sensor,day', [('house01;echo bad', '2007-01-01'), ('house01', 'not-a-date')])
def test_invalid_query_never_launches_docker(tmp_path, monkeypatch, sensor, day):
    experiment(tmp_path)
    def unexpected(*args, **kwargs):
        pytest.fail('Docker should not run for invalid input')
    monkeypatch.setattr('energy_streaming.dashboard.subprocess.run', unexpected)
    with pytest.raises(ValueError):
        query_day(tmp_path, 'smoke-test', sensor, day)


def test_query_uses_separate_arguments_and_saves_only_the_returned_rows(tmp_path, monkeypatch):
    path = experiment(tmp_path)
    answer = {'measurements': [{'power_kw': 2.0}], 'windows': [], 'alerts': []}
    calls = []
    def execute(command, **kwargs):
        calls.append((command, kwargs))
        return SimpleNamespace(stdout=json.dumps(answer))
    monkeypatch.setattr('energy_streaming.dashboard.subprocess.run', execute)
    result = query_day(tmp_path, 'smoke-test', 'house01', '2007-01-01')
    command, options = calls[0]
    assert command[-2:] == ['house01', '2007-01-01']
    assert 'ENERGY_RUN_ID=smoke-test' in command
    assert options['timeout'] == 25 and options['check']
    assert not options.get('shell', False)
    assert result['measurements'] == answer['measurements']
    assert result['origin'] == 'cassandra'
    assert json.loads((path / 'query-results.json').read_text()) == result


def test_bad_query_response_does_not_replace_saved_results(tmp_path, monkeypatch):
    path = experiment(tmp_path)
    existing = {'measurements': [{'power_kw': 1}], 'windows': [], 'alerts': []}
    target = path / 'query-results.json'
    target.write_text(json.dumps(existing))
    monkeypatch.setattr('energy_streaming.dashboard.subprocess.run', lambda *a, **k: SimpleNamespace(stdout='{"unexpected": true}'))
    with pytest.raises(ValueError, match='Réponse Cassandra'):
        query_day(tmp_path, 'smoke-test', 'house01', '2007-01-01')
    assert json.loads(target.read_text()) == existing


def test_only_folders_with_reports_are_experiments(tmp_path):
    experiment(tmp_path)
    transfer = tmp_path / 'reports' / 'transfer'
    transfer.mkdir()
    (transfer / 'kit.zip').write_bytes(b'PK')
    calibration = tmp_path / 'reports' / 'calibration-1'
    calibration.mkdir()
    (calibration / 'calibration.json').write_text(json.dumps({'calibrated_threshold_kw': 4.31}))
    runs = list_runs(tmp_path)
    assert [run['run_id'] for run in runs] == ['smoke-test']
    assert runs[0]['count'] == 5
    with pytest.raises(FileNotFoundError):
        load_run(tmp_path, 'transfer')


def test_run_sums_producer_reports_and_attaches_calibration(tmp_path):
    path = experiment(tmp_path)
    for index in range(2):
        (path / f'producer-{index}.json').write_text(json.dumps({'messages_sent': 6, 'requested_rate': 5.0, 'elapsed_seconds': 1.0}))
    calibration = tmp_path / 'reports' / 'calibration-1'
    calibration.mkdir()
    (calibration / 'calibration.json').write_text(json.dumps({'calibrated_threshold_kw': 4.31}))
    result = load_run(tmp_path, 'smoke-test')
    assert result['producer'] == {'messages_sent': 12, 'runs': 2, 'requested_rate': 5.0, 'elapsed_seconds': 2.0}
    assert result['plan']['count'] == 5
    assert result['calibration']['calibrated_threshold_kw'] == 4.31
