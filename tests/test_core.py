"""Independent small truths: identity, replay faults, contract and metrics."""
import json
from pathlib import Path
import pytest
from energy_streaming.config import Settings
from energy_streaming.metrics import percentile, summarise
from energy_streaming.source import envelope, messages

FIXTURE = Path(__file__).parent / "fixtures/household_small.txt"


def test_stable_identity_ignores_delivery_time_but_not_original_record():
    a = envelope({}, "source-a", 1, emitted_at_ms=1)
    b = envelope({}, "source-a", 1, emitted_at_ms=2)
    assert a["event_id"] == b["event_id"]
    assert a["event_id"] != envelope({}, "source-b", 1)["event_id"]
    assert a["event_id"] != envelope({}, "source-a", 2)["event_id"]


def test_controlled_duplicate_keeps_id_and_original_value():
    rows = list(messages(FIXTURE, count=5, duplicate_every=5))
    assert len(rows) == 6
    assert rows[-1]["event_id"] == rows[-2]["event_id"]
    assert rows[-1]["measurement"] == rows[-2]["measurement"]
    assert len({r["event_id"] for r in rows}) == 5


def test_delays_reorder_delivery_without_changing_measurement_time():
    rows = list(messages(FIXTURE, count=5, delay_every=2, delay_rows=2))
    assert [r["source_line"] for r in rows] == [1, 3, 2, 5, 4]
    assert len({r["event_id"] for r in rows}) == 5
    assert next(r for r in rows if r["source_line"] == 2)["measurement"]["Time"] == "10:01:00"


def test_labelled_spike_does_not_modify_original_file():
    before = FIXTURE.read_bytes()
    rows = list(messages(FIXTURE, count=5, spike_line=5, spike_kw=9))
    assert rows[-1]["measurement"]["Global_active_power"] == "9"
    assert rows[-1]["injection"] == "labelled_spike"
    assert FIXTURE.read_bytes() == before


def test_checkpoint_contract_changes_when_answers_could_change():
    baseline = Settings()
    assert baseline.fingerprint != Settings(threshold_kw=3).fingerprint
    assert baseline.fingerprint != Settings(watermark_minutes=20).fingerprint
    assert baseline.fingerprint == Settings(max_offsets=200).fingerprint
    with pytest.raises(ValueError):
        Settings(run_id="../escape")
    with pytest.raises(ValueError):
        Settings(threshold_kw=float("nan"))


def test_nearest_rank_percentile_and_minimum_sample_size(tmp_path):
    assert percentile(list(range(1, 101))) == 95
    assert percentile([]) is None
    target = tmp_path / "measurements"
    target.mkdir()
    (target / "0.json").write_text(json.dumps({"ack_latencies_ms": list(range(99))}))
    assert summarise(tmp_path)["measurement_ack_p95_ms"] is None
    (target / "1.json").write_text(json.dumps({"ack_latencies_ms": [99]}))
    assert summarise(tmp_path)["measurement_ack_p95_ms"] == 94


def test_failed_download_never_promotes_partial_archive(tmp_path, monkeypatch):
    from energy_streaming.source import acquire
    import io
    monkeypatch.setattr('energy_streaming.source.urllib.request.urlopen', lambda *a, **k: io.BytesIO(b'not a complete zip'))
    with pytest.raises(ValueError, match='complete ZIP'):
        acquire(tmp_path / 'raw', tmp_path / 'manifest.json')
    assert not (tmp_path / 'raw/household_power_consumption.zip').exists()
    assert not (tmp_path / 'raw/household_power_consumption.download').exists()
    assert not (tmp_path / 'manifest.json').exists()


def test_failed_pipeline_start_keeps_original_error_and_stops_spark(monkeypatch):
    import runpy
    import sys
    from types import SimpleNamespace
    from energy_streaming import cassandra_io, pipeline
    stopped = []
    monkeypatch.setattr(cassandra_io, 'initialise', lambda settings: None)
    monkeypatch.setattr(pipeline, 'session', lambda settings: SimpleNamespace(stop=lambda: stopped.append(True)))
    def fail_start(*args):
        raise RuntimeError('original startup failure')
    monkeypatch.setattr(pipeline, 'start', fail_start)
    monkeypatch.setattr(sys, 'argv', ['stream.py', '--drain-and-exit'])
    with pytest.raises(RuntimeError, match='original startup failure'):
        runpy.run_path(str(Path(__file__).parents[1] / 'jobs/stream.py'), run_name='__main__')
    assert stopped == [True]
