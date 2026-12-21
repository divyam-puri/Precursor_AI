"""In-memory metrics collector.

State lives only in process memory and is lost on restart. Only aggregate
counters are kept; individual events (and therefore any identifying detail
such as routes or timestamps) are never retained.
"""
from __future__ import annotations

import threading
from collections import Counter
from datetime import datetime, timezone

from app.schemas.telemetry import (
    ErrorSummary,
    LatencySummary,
    TelemetryEvent,
    TelemetrySummary,
)


class MetricsCollector:
    """Thread-safe aggregate counters for validated telemetry events.

    Error definition: a 4xx response is a client error, a 5xx response is a
    server error; ``total_errors`` is their sum.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._collecting_since = datetime.now(timezone.utc)
        self._last_event_received_at: datetime | None = None
        self._total_requests = 0
        self._by_status: Counter[int] = Counter()
        self._latency_sum_ms = 0.0
        self._latency_max_ms: float | None = None
        self._client_errors = 0
        self._server_errors = 0

    def record(self, event: TelemetryEvent) -> None:
        """Fold one already-validated event into the aggregates."""
        with self._lock:
            self._total_requests += 1
            self._by_status[event.status_code] += 1
            self._latency_sum_ms += event.duration_ms
            if self._latency_max_ms is None or event.duration_ms > self._latency_max_ms:
                self._latency_max_ms = event.duration_ms
            if 400 <= event.status_code < 500:
                self._client_errors += 1
            elif event.status_code >= 500:
                self._server_errors += 1
            self._last_event_received_at = datetime.now(timezone.utc)

    def summary(self) -> TelemetrySummary:
        """Return a consistent snapshot of the collected metrics."""
        with self._lock:
            total = self._total_requests
            total_errors = self._client_errors + self._server_errors
            average = round(self._latency_sum_ms / total, 3) if total else None
            maximum = round(self._latency_max_ms, 3) if self._latency_max_ms is not None else None
            return TelemetrySummary(
                total_requests=total,
                requests_by_status_code={str(code): n for code, n in sorted(self._by_status.items())},
                latency=LatencySummary(average_ms=average, maximum_ms=maximum),
                errors=ErrorSummary(
                    client_errors_4xx=self._client_errors,
                    server_errors_5xx=self._server_errors,
                    total_errors=total_errors,
                    error_rate=round(total_errors / total, 6) if total else None,
                ),
                collecting_since=self._collecting_since,
                last_event_received_at=self._last_event_received_at,
            )
