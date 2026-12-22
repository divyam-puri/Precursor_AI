"""Independent metrics per (application_id, environment) pair.

Each pair gets its own ``MetricsCollector``, so calculations, error definitions
and locking are identical to the global summary. State is in memory only.
"""
from __future__ import annotations

import threading

from app.collector.metrics import MetricsCollector
from app.schemas.telemetry import TelemetryEvent, TelemetrySummary

PairKey = tuple[str, str]


class AggregationService:
    """Thread-safe registry of per-pair collectors, bounded by ``max_pairs``.

    The bound matters because ingestion is unauthenticated: without it, a client
    sending random application IDs could grow memory without limit.
    """

    def __init__(self, max_pairs: int = 1000) -> None:
        if max_pairs < 1:
            raise ValueError("max_pairs must be >= 1")
        self._max_pairs = max_pairs
        self._lock = threading.Lock()
        self._collectors: dict[PairKey, MetricsCollector] = {}
        self._dropped_events = 0

    def record(self, event: TelemetryEvent) -> bool:
        """Aggregate an event. Returns False if a new pair exceeds the limit."""
        key = (event.application_id, event.environment)
        with self._lock:
            collector = self._collectors.get(key)
            if collector is None:
                if len(self._collectors) >= self._max_pairs:
                    self._dropped_events += 1
                    return False
                collector = self._collectors[key] = MetricsCollector()
        collector.record(event)
        return True

    def summary(self, application_id: str, environment: str) -> TelemetrySummary | None:
        """Snapshot for one pair, or None if nothing was recorded for it."""
        with self._lock:
            collector = self._collectors.get((application_id, environment))
        return collector.summary() if collector else None

    def pairs(self) -> list[PairKey]:
        with self._lock:
            return sorted(self._collectors)

    @property
    def dropped_events(self) -> int:
        """Events not aggregated per pair because the limit was reached."""
        with self._lock:
            return self._dropped_events
