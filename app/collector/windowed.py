"""Bounded, time-windowed metrics per (application_id, environment) pair.

Only per-bucket aggregates are kept, never individual events. Events are bucketed
by server receive time. State is in memory only and resets on restart.

A missing event is not evidence of downtime. Each snapshot interval is one of:

* ``observed``: at least one accepted event was recorded.
* ``no_events``: the pair was tracked and nothing was recorded. This may be zero
  traffic, or telemetry that never reached this service.
* ``unavailable``: nothing was recorded and nothing can be said, because the pair
  was not yet tracked or telemetry is known to have been lost. Metrics are None.
"""
from __future__ import annotations

import math
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from app.schemas.telemetry import TelemetryEvent

PairKey = tuple[str, str]
Clock = Callable[[], float]  # seconds since the Unix epoch


def _steady_clock() -> Clock:
    """Epoch time anchored once, then advanced by the monotonic clock."""
    wall, mono = time.time(), time.monotonic()
    return lambda: wall + (time.monotonic() - mono)


def _utc(seconds: float) -> datetime:
    return datetime.fromtimestamp(seconds, tz=timezone.utc)


class _Bucket:
    __slots__ = ("requests", "latency_sum", "latency_max", "client_errors", "server_errors")

    def __init__(self) -> None:
        self.requests = 0
        self.latency_sum = 0.0
        self.latency_max = 0.0
        self.client_errors = 0
        self.server_errors = 0


class _Pair:
    __slots__ = ("tracked_since", "buckets", "lost")

    def __init__(self, tracked_since: float) -> None:
        self.tracked_since = tracked_since
        self.buckets: dict[int, _Bucket] = {}  # bucket index -> aggregates
        self.lost: set[int] = set()  # bucket indexes with known telemetry loss


@dataclass(frozen=True)
class Interval:
    start: datetime
    end: datetime
    complete: bool  # the interval has fully elapsed
    fully_observed: bool  # elapsed, tracked throughout, and no known loss
    status: str  # "observed" | "no_events" | "unavailable"
    telemetry_lost: bool
    request_count: int | None
    latency_sum_ms: float | None
    average_latency_ms: float | None
    maximum_latency_ms: float | None
    client_errors_4xx: int | None
    server_errors_5xx: int | None


@dataclass(frozen=True)
class PairSnapshot:
    application_id: str
    environment: str
    tracked_since: datetime
    generated_at: datetime
    intervals: tuple[Interval, ...]  # oldest first; the last one is still open


class WindowedMetricsCollector:
    """Thread-safe. Holds at most ``max_pairs * bucket_count`` buckets."""

    def __init__(
        self,
        bucket_seconds: int = 60,
        bucket_count: int = 120,
        max_pairs: int = 1000,
        clock: Clock | None = None,
    ) -> None:
        if min(bucket_seconds, bucket_count, max_pairs) < 1:
            raise ValueError("bucket_seconds, bucket_count and max_pairs must be >= 1")
        self._bucket_seconds = bucket_seconds
        self._bucket_count = bucket_count
        self._max_pairs = max_pairs
        self._clock = clock or _steady_clock()
        self._lock = threading.Lock()
        self._pairs: dict[PairKey, _Pair] = {}
        self._dropped_events = 0
        self._now = self._clock()
        self._index = int(self._now // bucket_seconds)

    def _advance(self) -> None:
        """Move time forward (never back) and expire old data. Caller holds the lock."""
        now = self._clock()
        if not math.isfinite(now) or now <= self._now:
            return
        self._now = now
        index = int(now // self._bucket_seconds)
        if index == self._index:
            return
        self._index = index
        oldest = index - self._bucket_count + 1
        for key, pair in list(self._pairs.items()):
            for stale in [i for i in pair.buckets if i < oldest]:
                del pair.buckets[stale]
            pair.lost = {i for i in pair.lost if i >= oldest}
            if not pair.buckets and not pair.lost:
                del self._pairs[key]

    def record(self, event: TelemetryEvent) -> bool:
        """Aggregate an accepted event. False means dropped: pair limit reached."""
        key = (event.application_id, event.environment)
        with self._lock:
            self._advance()
            pair = self._pairs.get(key)
            if pair is None:
                if len(self._pairs) >= self._max_pairs:
                    self._dropped_events += 1
                    return False
                pair = self._pairs[key] = _Pair(self._now)
            bucket = pair.buckets.get(self._index)
            if bucket is None:
                bucket = pair.buckets[self._index] = _Bucket()
            bucket.requests += 1
            bucket.latency_sum += event.duration_ms
            bucket.latency_max = max(bucket.latency_max, event.duration_ms)
            if 400 <= event.status_code < 500:
                bucket.client_errors += 1
            elif event.status_code >= 500:
                bucket.server_errors += 1
        return True

    def mark_loss(self, application_id: str, environment: str) -> None:
        """Note that this pair's telemetry arrived in this interval but was not counted.

        Does nothing for an untracked pair, whose snapshot is already None. This
        way lost events never allocate a pair or use up pair capacity.
        """
        with self._lock:
            self._advance()
            pair = self._pairs.get((application_id, environment))
            if pair is not None:
                pair.lost.add(self._index)

    def snapshot(self, application_id: str, environment: str) -> PairSnapshot | None:
        """Consistent view of one pair. None means not tracked, not zero traffic."""
        with self._lock:
            self._advance()
            pair = self._pairs.get((application_id, environment))
            if pair is None:
                return None
            first = self._index - self._bucket_count + 1
            intervals = tuple(self._interval(pair, i) for i in range(first, self._index + 1))
            return PairSnapshot(
                application_id, environment, _utc(pair.tracked_since), _utc(self._now), intervals
            )

    def _interval(self, pair: _Pair, index: int) -> Interval:
        start = index * self._bucket_seconds
        end = start + self._bucket_seconds
        complete = index < self._index
        lost = index in pair.lost
        bucket = pair.buckets.get(index)
        if bucket is not None:
            status = "observed"
        elif lost or end <= pair.tracked_since:
            status = "unavailable"
        else:
            status = "no_events"
        known = status != "unavailable"
        requests = bucket.requests if bucket else 0
        return Interval(
            start=_utc(start),
            end=_utc(end),
            complete=complete,
            fully_observed=complete and not lost and start >= pair.tracked_since,
            status=status,
            telemetry_lost=lost,
            request_count=requests if known else None,
            latency_sum_ms=(bucket.latency_sum if bucket else 0.0) if known else None,
            average_latency_ms=bucket.latency_sum / requests if bucket else None,
            maximum_latency_ms=bucket.latency_max if bucket else None,
            client_errors_4xx=(bucket.client_errors if bucket else 0) if known else None,
            server_errors_5xx=(bucket.server_errors if bucket else 0) if known else None,
        )

    def pairs(self) -> list[PairKey]:
        with self._lock:
            self._advance()
            return sorted(self._pairs)

    def bucket_total(self) -> int:
        with self._lock:
            self._advance()
            return sum(len(pair.buckets) for pair in self._pairs.values())

    @property
    def dropped_events(self) -> int:
        """Accepted events left out of the windows because of the pair limit."""
        with self._lock:
            return self._dropped_events
