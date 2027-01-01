"""Deterministic baselines from windowed metrics.

Pure functions over ``Interval`` objects: no state, I/O or framework code.
Only fully observed, loss-free buckets that recorded events enter a baseline,
so missing telemetry is never treated as zero traffic.
"""
from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import Enum

from app.collector.windowed import Interval


class Signal(str, Enum):
    LATENCY = "latency"  # per-bucket mean latency, ms
    ERRORS = "errors"  # per-bucket 5xx rate
    VOLUME = "volume"  # requests per bucket


class BaselineStatus(str, Enum):
    OK = "ok"
    # The configured window can never hold enough buckets: fix the configuration.
    CAPACITY_TOO_SMALL = "window_capacity_too_small"
    # The window is large enough, but too few buckets qualify so far.
    INSUFFICIENT_HISTORY = "insufficient_history"


@dataclass(frozen=True)
class Baseline:
    median: float
    mad: float | None  # None for the error rate, whose rule does not use it
    samples: int
    first_start: datetime
    last_end: datetime


@dataclass(frozen=True)
class BaselineResult:
    status: BaselineStatus
    samples: int  # eligible reference buckets found
    baseline: Baseline | None  # set only when status is OK


def median(values: Sequence[float]) -> float:
    """Median; the mean of the two middle values for an even count."""
    if not values:
        raise ValueError("median of an empty sequence")
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return float(ordered[middle])
    return (ordered[middle - 1] + ordered[middle]) / 2


def mad(values: Sequence[float], center: float) -> float:
    """Median absolute deviation from ``center``, unscaled."""
    return median([abs(value - center) for value in values])


def required_capacity(min_history: int, gap_buckets: int, target_buckets: int) -> int:
    """Smallest bucket count that fits history, gap, targets and the open bucket."""
    return min_history + gap_buckets + target_buckets + 1


def split_intervals(
    intervals: Sequence[Interval], target_buckets: int, gap_buckets: int
) -> tuple[tuple[Interval, ...], tuple[Interval, ...]]:
    """Return ``(reference candidates, targets)``, oldest first.

    The last interval is still open and is in neither. Targets are empty when the
    window cannot hold all of them.
    """
    if target_buckets < 1 or gap_buckets < 0:
        raise ValueError("target_buckets must be >= 1 and gap_buckets >= 0")
    first_target = len(intervals) - 1 - target_buckets
    if first_target < 0:
        return (), ()
    reference_end = max(first_target - gap_buckets, 0)
    return tuple(intervals[:reference_end]), tuple(intervals[first_target:-1])


def _value(interval: Interval, signal: Signal, min_requests: int) -> float | None:
    """The bucket's value for ``signal``, or None if it must not be used."""
    if not interval.fully_observed or interval.telemetry_lost or interval.status != "observed":
        return None
    requests = interval.request_count
    if signal is Signal.VOLUME:
        return float(requests)
    if requests < min_requests:
        return None
    if signal is Signal.LATENCY:
        return interval.average_latency_ms
    return interval.server_errors_5xx / requests


def build_baseline(
    intervals: Sequence[Interval],
    signal: Signal,
    *,
    target_buckets: int,
    gap_buckets: int,
    min_history: int,
    min_requests: int,
) -> BaselineResult:
    """Baseline for one signal of one pair, from that pair's snapshot intervals."""
    if min_history < 1 or min_requests < 1:
        raise ValueError("min_history and min_requests must be >= 1")
    candidates, _ = split_intervals(intervals, target_buckets, gap_buckets)
    used = [(i, v) for i in candidates if (v := _value(i, signal, min_requests)) is not None]
    samples = len(used)

    if len(intervals) < required_capacity(min_history, gap_buckets, target_buckets):
        return BaselineResult(BaselineStatus.CAPACITY_TOO_SMALL, samples, None)
    if samples < min_history:
        return BaselineResult(BaselineStatus.INSUFFICIENT_HISTORY, samples, None)

    values = [value for _, value in used]
    center = median(values)
    spread = None if signal is Signal.ERRORS else mad(values, center)
    baseline = Baseline(center, spread, samples, used[0][0].start, used[-1][0].end)
    return BaselineResult(BaselineStatus.OK, samples, baseline)


def active_fraction(candidates: Iterable[Interval]) -> float | None:
    """Share of usable candidate buckets that had events.

    A trailing silent run is ignored, so an ongoing silence does not dilute the
    history it is compared with. None if no bucket had events.
    """
    active = [
        i.status == "observed"
        for i in candidates
        if i.fully_observed and not i.telemetry_lost
    ]
    while active and not active[-1]:
        active.pop()
    return sum(active) / len(active) if active else None
