"""Integration of the windowed collector with the detector."""
import threading
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app.collector.windowed import WindowedMetricsCollector
from app.config import Settings
from app.main import create_app
from app.risk_engine.detector import DetectionState as State
from app.risk_engine.detector import DetectorPolicy
from app.schemas.telemetry import TelemetryEvent
from app.services.assessment import assess_pair

URL = "/api/v1/telemetry"
APP, ENV = "lignin-portal", "production"
SMALL = DetectorPolicy(gap_buckets=1, min_history=5, min_requests=5)


class Clock:
    def __init__(self):
        self.now = 60_000.0  # a bucket boundary

    def __call__(self):
        return self.now


def start(policy=SMALL, **settings):
    app = create_app(Settings(detector=policy, **settings))
    clock = Clock()
    app.state.windowed = WindowedMetricsCollector(clock=clock)
    return app, clock


def send(client, make_event, clock, buckets, per_bucket=10, **event):
    """Fill ``buckets`` whole buckets and move past each one."""
    for _ in range(buckets):
        for _ in range(per_bucket):
            assert client.post(URL, json=make_event(**event)).status_code == 202
        clock.now += 60


def run(app, application_id=APP, environment=ENV):
    return assess_pair(app.state.windowed, app.state.detector_policy, application_id, environment)


@pytest.mark.parametrize("breach, signal_name, rule", [
    ({"duration_ms": 900}, "latency", "latency_high"),
    ({"status_code": 500}, "errors", "error_severe"),
])
def test_normal_then_sustained_anomaly(make_event, breach, signal_name, rule):
    app, clock = start()
    client = TestClient(app)
    send(client, make_event, clock, 8)
    result = run(app)
    assert (result.state, result.reason_code) == (State.NORMAL, "all_signals_normal")

    send(client, make_event, clock, 1, **breach)
    assert run(app).reason_code == "breach_pending"
    send(client, make_event, clock, 1, **breach)
    result = run(app)
    assert (result.state, result.reason_code) == (State.ANOMALY, "sustained_anomaly")
    assert [(s.signal.value, s.rule_id) for s in result.signals if s.rule_id] == [(signal_name, rule)]


def test_default_policy_end_to_end(make_event):
    app, clock = start(DetectorPolicy())
    send(TestClient(app), make_event, clock, 37, per_bucket=20)
    assert run(app).state is State.NORMAL


def test_default_policy_normal_then_sustained_anomaly(make_event):
    app, clock = start(DetectorPolicy())
    client = TestClient(app)

    # Establish sufficient normal history.
    send(client, make_event, clock, 37, per_bucket=20)

    result = run(app)
    assert (result.state, result.reason_code) == (
        State.NORMAL,
        "all_signals_normal",
    )

    # First abnormal bucket: breach is not yet sustained.
    send(client, make_event, clock, 1, per_bucket=20, status_code=500)
    assert run(app).reason_code == "breach_pending"

    # Second abnormal bucket: sustained anomaly.
    send(client, make_event, clock, 1, per_bucket=20, status_code=500)

    result = run(app)
    assert (result.state, result.reason_code) == (
        State.ANOMALY,
        "sustained_anomaly",
    )
    assert [
        (signal.signal.value, signal.rule_id)
        for signal in result.signals
        if signal.rule_id
    ] == [("errors", "error_severe")]


def test_not_tracked_and_short_history(make_event):
    app, clock = start()
    result = run(app)
    assert (result.state, result.reason_code) == (State.TELEMETRY_UNAVAILABLE, "not_tracked")
    send(TestClient(app), make_event, clock, 3)
    result = run(app)
    assert (result.state, result.reason_code) == (State.INSUFFICIENT_DATA, "insufficient_history")


def test_incomplete_target_is_unavailable(make_event):
    app, clock = start()
    send(TestClient(app), make_event, clock, 1)
    assert run(app).reason_code == "target_incomplete"


def test_silence_is_no_traffic(make_event):
    app, clock = start()
    send(TestClient(app), make_event, clock, 8)
    clock.now += 120
    result = run(app)
    assert (result.state, result.unexpected_silence) == (State.NO_TRAFFIC, True)


def test_rejected_ingestion_is_loss_even_with_severe_errors(make_event):
    app, clock = start(storage_mode="memory")
    with TestClient(app) as client:
        send(client, make_event, clock, 2, status_code=500)
    # The lifespan has ended, so intake is closed and the request gets a 503.
    clock.now -= 60  # back into the last target bucket
    assert TestClient(app).post(URL, json=make_event()).status_code == 503
    clock.now += 60
    result = run(app)
    assert (result.state, result.reason_code) == (State.TELEMETRY_LOSS, "telemetry_loss")
    assert result.signals == ()


def test_pairs_are_independent(make_event):
    app, clock = start()
    client = TestClient(app)
    others = [("other-app", ENV), (APP, "staging")]
    for bucket in range(10):
        for application_id, environment in [(APP, ENV), *others]:
            failing = (application_id, environment) == (APP, ENV) and bucket >= 8
            for _ in range(10):
                event = make_event(application_id=application_id, environment=environment,
                                   status_code=500 if failing else 200)
                assert client.post(URL, json=event).status_code == 202
        clock.now += 60
    assert run(app).state is State.ANOMALY
    assert [run(app, *pair).state for pair in others] == [State.NORMAL, State.NORMAL]


@pytest.mark.parametrize("application_id, environment", [
    ("lignin-portal", "production"),
    ("  lignin-portal\t", " PRODUCTION \n"),
    ("Lignin-Portal", "Pre_Prod-2"),
])
def test_normalisation_matches_ingestion(make_event, application_id, environment):
    raw = make_event(application_id=application_id, environment=environment)
    event = TelemetryEvent(**raw)
    app, _ = start()
    assert TestClient(app).post(URL, json=raw).status_code == 202
    result = run(app, application_id, environment)
    assert (result.application_id, result.environment) == (event.application_id, event.environment)
    assert result.reason_code != "not_tracked"


def test_application_id_stays_case_sensitive(make_event):
    app, _ = start()
    TestClient(app).post(URL, json=make_event())
    assert run(app, APP.upper()).reason_code == "not_tracked"


def test_environment_variables_reach_the_assessment(make_event, monkeypatch):
    monkeypatch.setenv("PRECURSOR_DETECT_ERROR_SEVERE_MIN_COUNT", "50")
    monkeypatch.setenv("PRECURSOR_DETECT_MIN_HISTORY", "5")
    settings = Settings.from_env()
    app, clock = start(settings.detector)
    assert app.state.detector_policy is settings.detector
    send(TestClient(app), make_event, clock, 3, status_code=500)
    assert run(app).state is State.INSUFFICIENT_DATA  # 10 errors is under the custom 50
    result = assess_pair(app.state.windowed, DetectorPolicy(), APP, ENV)
    assert result.state is State.ANOMALY  # same data, default policy


def test_storage_mode_does_not_change_the_verdict(make_event):
    results = []
    for mode in ("disabled", "memory"):
        app, clock = start(storage_mode=mode)
        with TestClient(app) as client:
            send(client, make_event, clock, 10)
            results.append(run(app))
    assert results[0].state is State.NORMAL
    assert (results[0].state, results[0].signals) == (results[1].state, results[1].signals)


def event(application_id=APP):
    return SimpleNamespace(application_id=application_id, environment=ENV,
                           status_code=200, duration_ms=10.0)


def test_assessment_changes_no_recorded_data():
    clock = Clock()
    collector = WindowedMetricsCollector(clock=clock)
    collector.record(event())
    clock.now += 60
    before = collector.snapshot(APP, ENV)
    first = assess_pair(collector, SMALL, APP, ENV)
    assert assess_pair(collector, SMALL, APP, ENV) == first
    assess_pair(collector, SMALL, "unknown", ENV)
    assert collector.snapshot(APP, ENV) == before
    assert collector.pairs() == [(APP, ENV)]
    assert collector.dropped_events == 0


def test_concurrent_ingestion_is_not_disturbed():
    clock = Clock()
    collector = WindowedMetricsCollector(clock=clock)
    collector.record(event())
    errors = []

    def write():
        try:
            for _ in range(2000):
                collector.record(event())
        except Exception as exc:  # surfaced by the assertion below
            errors.append(exc)

    writers = [threading.Thread(target=write) for _ in range(4)]
    for thread in writers:
        thread.start()
    for _ in range(100):
        assess_pair(collector, SMALL, APP, ENV)
    for thread in writers:
        thread.join()
    assert errors == []
    assert collector.snapshot(APP, ENV).intervals[-1].request_count == 8001
