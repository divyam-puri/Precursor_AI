import threading
from datetime import datetime, timezone

import pytest

from app.schemas.telemetry import TelemetryEvent
from app.services.aggregation import AggregationService


def _event(app="app-a", env="production", status_code=200, duration_ms=10.0):
    return TelemetryEvent(
        application_id=app,
        timestamp=datetime.now(timezone.utc),
        route="/api/x",
        method="GET",
        status_code=status_code,
        duration_ms=duration_ms,
        environment=env,
    )


def test_empty():
    service = AggregationService()
    assert service.pairs() == []
    assert service.summary("app-a", "production") is None
    assert service.dropped_events == 0


def test_applications_and_environments_are_independent():
    service = AggregationService()
    service.record(_event("app-a", "production", 200, 10))
    service.record(_event("app-a", "production", 500, 30))
    service.record(_event("app-a", "staging", 404, 50))
    service.record(_event("app-b", "production", 200, 70))

    prod = service.summary("app-a", "production")
    assert prod.total_requests == 2
    assert prod.requests_by_status_code == {"200": 1, "500": 1}
    assert (prod.latency.average_ms, prod.latency.maximum_ms) == (20.0, 30.0)
    assert (prod.errors.total_errors, prod.errors.error_rate) == (1, 0.5)
    assert service.summary("app-a", "staging").errors.client_errors_4xx == 1
    assert service.summary("app-b", "production").total_requests == 1
    assert len(service.pairs()) == 3


def test_pair_limit_keeps_existing_pairs_working():
    service = AggregationService(max_pairs=1)
    assert service.record(_event("app-a")) is True
    assert service.record(_event("app-b")) is False
    assert service.record(_event("app-a")) is True
    assert service.pairs() == [("app-a", "production")]
    assert service.summary("app-a", "production").total_requests == 2
    assert service.dropped_events == 1


def test_invalid_limit():
    with pytest.raises(ValueError):
        AggregationService(max_pairs=0)


def test_concurrent_recording_including_pair_creation():
    service = AggregationService()

    def worker():
        for i in range(400):
            service.record(_event(f"app-{i % 4}"))

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert len(service.pairs()) == 4
    for i in range(4):
        assert service.summary(f"app-{i}", "production").total_requests == 800
