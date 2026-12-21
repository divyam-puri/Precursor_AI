import threading
from datetime import datetime, timezone

import pytest

from app.collector.metrics import MetricsCollector
from app.schemas.telemetry import TelemetryEvent


def _event(status_code=200, duration_ms=10.0) -> TelemetryEvent:
    return TelemetryEvent(
        application_id="lignin-portal",
        timestamp=datetime.now(timezone.utc),
        route="/api/x",
        method="GET",
        status_code=status_code,
        duration_ms=duration_ms,
        environment="test",
    )


def test_empty_summary():
    summary = MetricsCollector().summary()
    assert summary.total_requests == 0
    assert summary.requests_by_status_code == {}
    assert summary.latency.average_ms is None
    assert summary.latency.maximum_ms is None
    assert summary.errors.total_errors == 0
    assert summary.errors.error_rate is None
    assert summary.last_event_received_at is None


def test_aggregation():
    collector = MetricsCollector()
    for status, duration in [(200, 10), (200, 30), (404, 20), (500, 100)]:
        collector.record(_event(status, duration))

    summary = collector.summary()
    assert summary.total_requests == 4
    assert summary.requests_by_status_code == {"200": 2, "404": 1, "500": 1}
    assert summary.latency.average_ms == 40.0
    assert summary.latency.maximum_ms == 100.0
    assert summary.errors.client_errors_4xx == 1
    assert summary.errors.server_errors_5xx == 1
    assert summary.errors.total_errors == 2
    assert summary.errors.error_rate == 0.5
    assert summary.last_event_received_at is not None


@pytest.mark.parametrize("status", [100, 200, 204, 301, 399])
def test_non_error_statuses_not_counted_as_errors(status):
    collector = MetricsCollector()
    collector.record(_event(status))
    assert collector.summary().errors.total_errors == 0


def test_error_boundaries():
    collector = MetricsCollector()
    collector.record(_event(400))
    collector.record(_event(499))
    collector.record(_event(500))
    collector.record(_event(599))
    errors = collector.summary().errors
    assert (errors.client_errors_4xx, errors.server_errors_5xx) == (2, 2)


def test_concurrent_recording_is_consistent():
    collector = MetricsCollector()

    def worker():
        for _ in range(500):
            collector.record(_event(200, 5.0))

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    summary = collector.summary()
    assert summary.total_requests == 4000
    assert summary.requests_by_status_code == {"200": 4000}
    assert summary.latency.average_ms == 5.0
