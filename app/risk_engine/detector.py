"""Explainable, deterministic anomaly detection over one pair's snapshot.

Pure functions: no state, I/O, clock or framework code. The same snapshot and
policy always give the same result. Thresholds are initial heuristics, not
validated statistical guarantees. A verdict says what is unusual, never why, and
is not a prediction.
"""
from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass, fields
from datetime import datetime
from enum import Enum

from app.collector.windowed import Interval, PairSnapshot
from app.risk_engine.baseline import (
    Baseline,
    BaselineResult,
    BaselineStatus,
    Signal,
    active_fraction,
    build_baseline,
    split_intervals,
)

_MAD_SCALE = 1.4826  # makes MAD comparable to a standard deviation for normal data
_LATENCY_SCALE_FLOOR_MS = 1.0
_ERROR_RATE_FLOOR = 0.01
_ERROR_SIGMAS = 3.0
_TOLERANCE = 1e-9  # so that float rounding does not move a threshold boundary


class DetectionState(str, Enum):
    ANOMALY = "anomaly"
    NORMAL = "normal"
    INSUFFICIENT_DATA = "insufficient_data"
    NO_TRAFFIC = "no_traffic"
    TELEMETRY_LOSS = "telemetry_loss"
    TELEMETRY_UNAVAILABLE = "telemetry_unavailable"


@dataclass(frozen=True)
class DetectorPolicy:
    target_buckets: int = 2
    gap_buckets: int = 5
    min_history: int = 30
    min_requests: int = 20
    latency_z: float = 3.5
    latency_min_delta_ms: float = 100.0
    latency_min_ratio: float = 1.5
    error_min_count: int = 5
    error_min_delta: float = 0.05
    error_severe_min_count: int = 5
    error_severe_rate: float = 0.50
    volume_z: float = 4.0
    volume_spike_ratio: float = 2.0
    volume_drop_ratio: float = 0.5
    min_active_fraction: float = 0.90

    def __post_init__(self) -> None:
        for name in (
            "target_buckets", "gap_buckets", "min_history", "min_requests",
            "error_min_count", "error_severe_min_count",
        ):
            if type(getattr(self, name)) is not int:  # bool and 2.0 are rejected too
                raise ValueError(f"{name} must be an integer")
        for item in fields(self):
            if not math.isfinite(getattr(self, item.name)):
                raise ValueError(f"{item.name} must be finite")
        minimums = {
            "target_buckets": 1, "gap_buckets": 0, "min_history": 5, "min_requests": 1,
            "error_min_count": 1, "error_severe_min_count": 1,
            "latency_min_delta_ms": 0, "latency_min_ratio": 1,
        }
        for name, minimum in minimums.items():
            if getattr(self, name) < minimum:
                raise ValueError(f"{name} must be >= {minimum}")
        for name in ("error_min_delta", "error_severe_rate", "min_active_fraction"):
            if not 0 < getattr(self, name) <= 1:
                raise ValueError(f"{name} must be in (0, 1]")
        for name in ("latency_z", "volume_z"):
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be > 0")
        if self.volume_spike_ratio <= 1:
            raise ValueError("volume_spike_ratio must be > 1")
        if not 0 < self.volume_drop_ratio < 1:
            raise ValueError("volume_drop_ratio must be in (0, 1)")


@dataclass(frozen=True)
class Observation:
    """What one target bucket held. Counts are None unless events were recorded."""

    start: datetime
    end: datetime
    status: str
    telemetry_lost: bool
    fully_observed: bool
    request_count: int | None
    average_latency_ms: float | None
    server_errors_5xx: int | None


@dataclass(frozen=True)
class BucketCheck:
    value: float | None
    threshold: float | None  # effective boundary in the signal's unit
    matched_rules: tuple[str, ...]


@dataclass(frozen=True)
class SignalAssessment:
    signal: Signal
    state: DetectionState  # ANOMALY, NORMAL or INSUFFICIENT_DATA
    reason_code: str
    rule_id: str | None  # set only for an anomaly
    reason: str
    baseline: Baseline | None
    checks: tuple[BucketCheck, ...]  # one per target, oldest first
    breach_pending: bool


@dataclass(frozen=True)
class PairAssessment:
    application_id: str
    environment: str
    state: DetectionState
    reason_code: str
    reason: str
    generated_at: datetime | None
    targets: tuple[Observation, ...] = ()
    signals: tuple[SignalAssessment, ...] = ()
    unexpected_silence: bool | None = None  # only meaningful for NO_TRAFFIC
    silence_baseline: Baseline | None = None
    active_fraction: float | None = None


def _at_least(value: float, limit: float) -> bool:
    return value >= limit - _TOLERANCE


def _above(value: float, limit: float) -> bool:
    return value > limit + _TOLERANCE


def _observation(interval: Interval) -> Observation:
    seen = interval.status == "observed"
    return Observation(
        interval.start,
        interval.end,
        interval.status,
        interval.telemetry_lost,
        interval.fully_observed,
        interval.request_count if seen else None,
        interval.average_latency_ms if seen else None,
        interval.server_errors_5xx if seen else None,
    )


def _baseline(intervals: Sequence[Interval], signal: Signal, policy: DetectorPolicy) -> BaselineResult:
    return build_baseline(
        intervals,
        signal,
        target_buckets=policy.target_buckets,
        gap_buckets=policy.gap_buckets,
        min_history=policy.min_history,
        min_requests=policy.min_requests,
    )


def _history_note(result: BaselineResult, policy: DetectorPolicy) -> str:
    if result.status is BaselineStatus.CAPACITY_TOO_SMALL:
        return "the configured window is too small to ever hold a baseline"
    return f"only {result.samples} of {policy.min_history} required reference buckets qualify"


def _latency_check(target: Observation, baseline: Baseline | None, policy: DetectorPolicy) -> BucketCheck:
    value = target.average_latency_ms
    if value is None or baseline is None or target.request_count < policy.min_requests:
        return BucketCheck(value, None, ())
    center = baseline.median
    scale = max(_MAD_SCALE * baseline.mad, _LATENCY_SCALE_FLOOR_MS)
    threshold = max(
        center + policy.latency_z * scale,
        center + policy.latency_min_delta_ms,
        center * policy.latency_min_ratio,
    )
    breach = (
        _above((value - center) / scale, policy.latency_z)
        and _at_least(value - center, policy.latency_min_delta_ms)
        and _at_least(value, center * policy.latency_min_ratio)
    )
    return BucketCheck(value, threshold, ("latency_high",) if breach else ())


def _error_check(target: Observation, baseline: Baseline | None, policy: DetectorPolicy) -> BucketCheck:
    requests, errors = target.request_count, target.server_errors_5xx
    if requests is None:
        return BucketCheck(None, None, ())
    rate = errors / requests
    threshold = policy.error_severe_rate
    rules = []
    if errors >= policy.error_severe_min_count and _at_least(rate, policy.error_severe_rate):
        rules.append("error_severe")
    if baseline is not None and requests >= policy.min_requests:
        expected = max(baseline.median, _ERROR_RATE_FLOOR)
        sigma = math.sqrt(expected * (1 - expected) / requests)
        limit = expected + max(policy.error_min_delta, _ERROR_SIGMAS * sigma)
        threshold = min(threshold, limit)
        if errors >= policy.error_min_count and _at_least(rate, limit):
            rules.append("error_relative")
    return BucketCheck(rate, threshold, tuple(rules))


def _volume_check(
    target: Observation, baseline: Baseline | None, fraction: float | None, policy: DetectorPolicy
) -> BucketCheck:
    count = target.request_count
    if count is None or baseline is None or baseline.median < policy.min_requests:
        return BucketCheck(count, None, ())
    center = baseline.median
    scale = max(_MAD_SCALE * baseline.mad, math.sqrt(center))
    z = (count - center) / scale
    if count >= center:
        threshold = max(center + policy.volume_z * scale, center * policy.volume_spike_ratio)
        breach = _above(z, policy.volume_z) and _at_least(count, center * policy.volume_spike_ratio)
        return BucketCheck(count, threshold, ("volume_spike",) if breach else ())
    if fraction is None or not _at_least(fraction, policy.min_active_fraction):
        return BucketCheck(count, None, ())  # intermittent traffic: drops are not judged
    threshold = min(center - policy.volume_z * scale, center * policy.volume_drop_ratio)
    breach = _above(-z, policy.volume_z) and _at_least(center * policy.volume_drop_ratio, count)
    return BucketCheck(count, threshold, ("volume_drop",) if breach else ())


def _judge(
    signal: Signal,
    targets: tuple[Observation, ...],
    checks: tuple[BucketCheck, ...],
    result: BaselineResult,
    policy: DetectorPolicy,
    caveat: str | None = None,
) -> SignalAssessment:
    """Turn per-bucket checks into one signal verdict."""
    baseline = result.baseline
    silent = any(t.status == "no_events" for t in targets)
    breached = [bool(c.matched_rules) for c in checks]

    rule = None
    if all(breached):
        if signal is Signal.ERRORS:
            severe = all("error_severe" in c.matched_rules for c in checks)
            rule = "error_severe" if severe else "error_relative"
        elif len({c.matched_rules for c in checks}) == 1:  # same direction
            rule = checks[0].matched_rules[0]

    low_volume = (
        signal is Signal.VOLUME and baseline is not None and baseline.median < policy.min_requests
    )
    low_requests = signal is not Signal.VOLUME and any(
        t.request_count is not None and t.request_count < policy.min_requests for t in targets
    )
    pending = any(breached) and rule is None

    if rule is not None:
        state, code = DetectionState.ANOMALY, rule
        pairs = ", ".join(f"{c.value:.4g} (boundary {c.threshold:.4g})" for c in checks)
        reason = f"{rule} in all {len(targets)} target buckets: {pairs}"
        if baseline is not None:
            reason += f"; reference median {baseline.median:.4g} from {baseline.samples} buckets"
        if rule == "error_severe":
            reason += "; the severe rule needs no history"
    else:
        state = DetectionState.INSUFFICIENT_DATA
        if silent:
            code, reason = "silent_target_bucket", "a target bucket has no events"
        elif baseline is None:
            code, reason = result.status.value, _history_note(result, policy)
        elif low_volume:
            code = "low_baseline_volume"
            reason = f"reference median {baseline.median:.4g} is below {policy.min_requests} requests"
        elif low_requests:
            code = "low_request_count"
            reason = f"a target bucket has fewer than {policy.min_requests} requests"
        elif pending:
            code, reason = "breach_pending", "a breach is not yet confirmed in all target buckets"
        else:
            state, code = DetectionState.NORMAL, "within_thresholds"
            reason = f"no sustained breach against {baseline.samples} reference buckets"
        if pending and code != "breach_pending":
            reason += "; some target buckets breached (pending confirmation)"
    if caveat:
        reason += f"; {caveat}"
    return SignalAssessment(signal, state, code, rule, reason, baseline, checks, pending)


def assess(
    application_id: str,
    environment: str,
    snapshot: PairSnapshot | None,
    policy: DetectorPolicy = DetectorPolicy(),
) -> PairAssessment:
    """Assess the latest complete buckets of one application/environment pair."""

    def result(state: DetectionState, code: str, reason: str, **extra: object) -> PairAssessment:
        generated_at = snapshot.generated_at if snapshot else None
        return PairAssessment(application_id, environment, state, code, reason, generated_at, **extra)

    if snapshot is None:
        return result(
            DetectionState.TELEMETRY_UNAVAILABLE,
            "not_tracked",
            "no telemetry is held for this pair; this says nothing about whether the application is up",
        )
    if (snapshot.application_id, snapshot.environment) != (application_id, environment):
        raise ValueError("snapshot belongs to a different application/environment pair")

    intervals = snapshot.intervals
    candidates, target_intervals = split_intervals(
        intervals, policy.target_buckets, policy.gap_buckets
    )
    if not target_intervals:
        return result(
            DetectionState.INSUFFICIENT_DATA,
            BaselineStatus.CAPACITY_TOO_SMALL.value,
            "the configured window cannot hold the target buckets",
        )
    targets = tuple(_observation(i) for i in target_intervals)

    # Data quality comes before every rule, including the severe 5xx rule.
    if any(t.telemetry_lost for t in targets):
        return result(
            DetectionState.TELEMETRY_LOSS,
            "telemetry_loss",
            "telemetry was lost in a target bucket; counts shown are partial and no verdict is given",
            targets=targets,
        )
    if any(t.status == "unavailable" or not t.fully_observed for t in targets):
        return result(
            DetectionState.TELEMETRY_UNAVAILABLE,
            "target_incomplete",
            "a target bucket was not fully observed; no verdict is given",
            targets=targets,
        )

    fraction = active_fraction(candidates)
    volume = _baseline(intervals, Signal.VOLUME, policy)

    if all(t.status == "no_events" for t in targets):
        expected = None
        if volume.baseline is not None:
            expected = volume.baseline.median >= policy.min_requests and _at_least(
                fraction, policy.min_active_fraction
            )
        note = {
            True: "traffic was expected from history",
            False: "history does not show steady traffic",
            None: "history is too short to say whether traffic was expected",
        }[expected]
        return result(
            DetectionState.NO_TRAFFIC,
            "no_events",
            f"no events received; {note}. Idle traffic, an outage and failed delivery look the same",
            targets=targets,
            unexpected_silence=expected,
            silence_baseline=volume.baseline,
            active_fraction=fraction,
        )

    # Said in the reasons whenever the drop rule is switched off, whatever the verdict.
    drop_caveat = None
    if (
        volume.baseline is not None
        and volume.baseline.median >= policy.min_requests
        and not _at_least(fraction, policy.min_active_fraction)
    ):
        drop_caveat = (
            f"volume drops were not evaluated (intermittent traffic: active fraction {fraction:.4g} "
            f"is below {policy.min_active_fraction:.4g}), so this is not evidence that "
            "the application or traffic is healthy"
        )

    latency = _baseline(intervals, Signal.LATENCY, policy)
    errors = _baseline(intervals, Signal.ERRORS, policy)
    signals = (
        _judge(Signal.LATENCY, targets,
               tuple(_latency_check(t, latency.baseline, policy) for t in targets), latency, policy),
        _judge(Signal.ERRORS, targets,
               tuple(_error_check(t, errors.baseline, policy) for t in targets), errors, policy),
        _judge(Signal.VOLUME, targets,
               tuple(_volume_check(t, volume.baseline, fraction, policy) for t in targets),
               volume, policy, drop_caveat),
    )
    extra = {"targets": targets, "signals": signals, "active_fraction": fraction}
    suffix = f"; {drop_caveat}" if drop_caveat else ""

    anomalous = [s.signal.value for s in signals if s.state is DetectionState.ANOMALY]
    if anomalous:
        return result(DetectionState.ANOMALY, "sustained_anomaly",
                      f"sustained anomaly in: {', '.join(anomalous)}{suffix}", **extra)
    if all(s.state is DetectionState.NORMAL for s in signals):
        within = "no evaluated rule was breached" if drop_caveat else "all three signals are within thresholds"
        return result(DetectionState.NORMAL, "all_signals_normal", within + suffix, **extra)

    codes = {s.reason_code for s in signals if s.state is DetectionState.INSUFFICIENT_DATA}
    code = next(
        (c for c in ("silent_target_bucket", BaselineStatus.CAPACITY_TOO_SMALL.value,
                     BaselineStatus.INSUFFICIENT_HISTORY.value, "breach_pending") if c in codes),
        "signals_not_evaluable",
    )
    waiting = [s.signal.value for s in signals if s.state is DetectionState.INSUFFICIENT_DATA]
    reason = f"cannot give a verdict for: {', '.join(waiting)}"
    pending = [s.signal.value for s in signals if s.breach_pending]
    if pending:
        reason += f"; breach pending in: {', '.join(pending)}"
    return result(DetectionState.INSUFFICIENT_DATA, code, reason + suffix, **extra)
