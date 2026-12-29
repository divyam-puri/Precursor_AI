import threading
from types import SimpleNamespace

import pytest

from app.collector.windowed import WindowedMetricsCollector
from app.config import ConfigurationError, Settings

URL = "/api/v1/telemetry"


class FakeClock:
    def __init__(self, now=6000.0):  # a bucket boundary
        self.now = now

    def __call__(self):
        return self.now


def ev(app="a", env="production", status=200, ms=10.0):
    return SimpleNamespace(application_id=app, environment=env, status_code=status, duration_ms=ms)


def make(**kwargs):
    clock = FakeClock()
    return WindowedMetricsCollector(clock=clock, **kwargs), clock


def last(collector, app="a", env="production"):
    return collector.snapshot(app, env).intervals[-1]


def test_empty():
    c, _ = make()
    assert c.pairs() == [] and c.snapshot("a", "production") is None
    assert c.bucket_total() == 0 and c.dropped_events == 0


def test_bucket_aggregation_and_errors():
    c, _ = make()
    for status, ms in [(200, 10), (404, 20), (500, 60)]:
        c.record(ev(status=status, ms=ms))
    i = last(c)
    assert (i.request_count, i.latency_sum_ms, i.average_latency_ms, i.maximum_latency_ms) == (3, 90, 30, 60)
    assert (i.client_errors_4xx, i.server_errors_5xx) == (1, 1)


def test_isolation():
    c, _ = make()
    c.record(ev("a", "production"))
    c.record(ev("a", "staging"))
    c.record(ev("b", "production"))
    assert len(c.pairs()) == 3
    assert last(c).request_count == 1


def test_rollover_and_virtual_intervals():
    c, clock = make(bucket_count=5)
    c.record(ev())
    clock.now += 180
    c.record(ev())
    intervals = c.snapshot("a", "production").intervals
    assert [i.status for i in intervals] == ["unavailable", "observed", "no_events", "no_events", "observed"]
    assert [i.request_count for i in intervals] == [None, 1, 0, 0, 1]
    assert [i.complete for i in intervals] == [True, True, True, True, False]
    assert c.bucket_total() == 2  # empty intervals allocate nothing


def test_loss_is_isolated_to_its_pair():
    c, clock = make(bucket_count=3)
    pairs = [("a", "development"), ("a", "production"), ("b", "development")]
    for app, env in pairs:
        c.record(ev(app, env))
    clock.now += 60
    c.mark_loss("a", "development")
    clock.now += 60
    lost = c.snapshot("a", "development").intervals[1]
    assert (lost.status, lost.request_count, lost.telemetry_lost) == ("unavailable", None, True)
    assert not lost.fully_observed
    for app, env in pairs[1:]:
        other = c.snapshot(app, env).intervals[1]
        assert (other.status, other.request_count, other.telemetry_lost) == ("no_events", 0, False)
        assert other.fully_observed


def test_loss_keeps_counts_already_recorded():
    c, _ = make()
    c.record(ev())
    c.mark_loss("a", "production")
    i = last(c)
    assert (i.status, i.request_count, i.telemetry_lost) == ("observed", 1, True)


def test_loss_marks_expire():
    c, clock = make(bucket_count=2)
    c.record(ev())
    c.mark_loss("a", "production")
    clock.now += 60
    c.record(ev())
    clock.now += 60
    assert not any(i.telemetry_lost for i in c.snapshot("a", "production").intervals)
    assert c._pairs[("a", "production")].lost == set()


def test_loss_marker_keeps_pair_after_its_buckets_expire():
    c, clock = make(bucket_count=3)
    c.record(ev())  # bucket 0
    clock.now += 60
    c.mark_loss("a", "production")  # bucket 1, while the pair is still tracked
    clock.now += 120  # bucket 3: the recorded bucket has expired, the marker has not
    snapshot = c.snapshot("a", "production")
    assert c.pairs() == [("a", "production")] and c.bucket_total() == 0
    lost = snapshot.intervals[0]  # bucket 1
    assert (lost.status, lost.telemetry_lost, lost.request_count) == ("unavailable", True, None)
    clock.now += 60  # bucket 4: the marker has expired too
    assert c.snapshot("a", "production") is None
    assert c.pairs() == []


def test_memory_bounds():
    c, clock = make(bucket_count=3, max_pairs=4)
    for _ in range(20):
        for n in range(10):
            c.record(ev(f"app-{n}"))
            c.mark_loss(f"app-{n}", "production")
        clock.now += 60
        assert len(c.pairs()) <= 4 and c.bucket_total() <= 12
        assert all(len(pair.lost) <= 3 for pair in c._pairs.values())


def test_capacity_and_dropped_events():
    c, _ = make(max_pairs=1)
    assert c.record(ev("a")) is True
    assert c.record(ev("b")) is False
    assert c.record(ev("a")) is True
    assert c.dropped_events == 1 and c.snapshot("b", "production") is None


def test_exhausted_capacity_is_counted_and_allocates_nothing():
    c, _ = make(max_pairs=2)
    c.record(ev("a"))
    c.record(ev("b"))
    for n in range(1000):
        assert c.record(ev(f"extra-{n}")) is False
        c.mark_loss(f"extra-{n}", "production")
    assert c.dropped_events == 1000
    assert c.pairs() == [("a", "production"), ("b", "production")]
    assert c.bucket_total() == 2
    assert c.record(ev("a")) is True and last(c).request_count == 2
    assert not last(c).telemetry_lost


def test_loss_for_untracked_pair_takes_no_capacity():
    c, _ = make(max_pairs=1)
    c.mark_loss("ghost", "production")
    assert c.pairs() == [] and c.record(ev("a")) is True


def test_idle_pair_expires_and_frees_capacity():
    c, clock = make(bucket_count=2, max_pairs=1)
    c.record(ev("a"))
    clock.now += 60
    assert c.pairs() == [("a", "production")]
    clock.now += 60
    assert c.record(ev("b")) is True
    assert c.pairs() == [("b", "production")]


def test_backward_clock_is_clamped():
    c, clock = make()
    c.record(ev())
    clock.now -= 3600
    c.record(ev())
    assert c.bucket_total() == 1 and last(c).request_count == 2


def test_concurrent_recording():
    c, _ = make()

    def worker():
        for i in range(500):
            c.record(ev(f"app-{i % 4}"))

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert [last(c, f"app-{n}").request_count for n in range(4)] == [1000] * 4


def test_settings():
    assert (Settings().window_bucket_seconds, Settings().window_bucket_count) == (60, 120)
    for bad in ({"window_bucket_seconds": 0}, {"window_bucket_count": 1441}):
        with pytest.raises(ConfigurationError):
            Settings(**bad)


# --- API integration (needs FastAPI and the fixtures in conftest.py) ---------- #
def windowed_last(client):
    return client.app.state.windowed.snapshot("lignin-portal", "production")


def test_api_feeds_window_with_storage_disabled(client, make_event):
    response = client.post(URL, json=make_event(status_code=500))
    assert (response.status_code, response.json()) == (202, {"status": "accepted"})
    assert windowed_last(client).intervals[-1].server_errors_5xx == 1


def test_api_rejected_event_is_not_counted(client, make_event):
    assert client.post(URL, json=make_event(method="FETCH")).status_code == 422
    assert windowed_last(client) is None


def test_api_503_is_not_counted(make_event):
    from fastapi.testclient import TestClient
    from app.main import create_app

    client = TestClient(create_app(Settings(storage_mode="memory")))  # no lifespan
    assert client.post(URL, json=make_event()).status_code == 503
    assert windowed_last(client) is None


def test_api_analytics_failure_is_isolated(client, make_event):
    class Exploding:
        def record(self, event):
            raise RuntimeError("boom")

        def mark_loss(self, application_id, environment):
            raise RuntimeError("boom")

    client.app.state.windowed = Exploding()
    response = client.post(URL, json=make_event())
    assert (response.status_code, response.json()) == (202, {"status": "accepted"})
    assert client.get(URL + "/summary").json()["total_requests"] == 1


class SelectiveIngestion:
    """Stands in for a full queue for one application."""

    enabled = True

    def submit(self, event):
        return not (event.application_id == "lignin-portal" and event.status_code == 500)


@pytest.mark.parametrize("failure", ["queue_full", "analytics"])
def test_api_loss_affects_only_the_failing_pair(make_event, monkeypatch, failure):
    from fastapi.testclient import TestClient
    from app.main import create_app

    app = create_app(Settings(storage_mode="memory"))
    app.state.ingestion = SelectiveIngestion()
    client = TestClient(app)
    lignin = make_event(environment="development")
    other = make_event(application_id="other-app", environment="development")
    for event in (lignin, other):
        response = client.post(URL, json=event)
        assert (response.status_code, response.json()) == (202, {"status": "accepted"})

    if failure == "queue_full":
        response = client.post(URL, json={**lignin, "status_code": 500})
        assert response.status_code == 503
        assert response.json() == {"detail": "Telemetry ingestion unavailable"}
    else:
        def explode(event):
            raise RuntimeError("boom")

        monkeypatch.setattr(app.state.windowed, "record", explode)
        assert client.post(URL, json=lignin).status_code == 202

    windows = app.state.windowed
    hit = windows.snapshot("lignin-portal", "development").intervals
    safe = windows.snapshot("other-app", "development").intervals
    assert any(i.telemetry_lost for i in hit)
    assert not any(i.telemetry_lost for i in safe)
    assert sum(i.request_count or 0 for i in hit) == 1
    assert sum(i.request_count or 0 for i in safe) == 1
    total = client.get(URL + "/summary").json()["total_requests"]
    assert total == (2 if failure == "queue_full" else 3)


def test_api_capacity_exhaustion_keeps_responses_unchanged(make_event):
    from fastapi.testclient import TestClient
    from app.main import create_app

    app = create_app(Settings(max_aggregation_pairs=1))
    with TestClient(app) as client:
        for name in ("lignin-portal", "other-app", "lignin-portal"):
            response = client.post(URL, json=make_event(application_id=name))
            assert (response.status_code, response.json()) == (202, {"status": "accepted"})
        assert client.get(URL + "/summary").json()["total_requests"] == 3
    assert app.state.windowed.dropped_events == 1
    assert app.state.windowed.pairs() == [("lignin-portal", "production")]
