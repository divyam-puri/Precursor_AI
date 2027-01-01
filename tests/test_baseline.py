import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.collector.windowed import Interval, WindowedMetricsCollector
from app.risk_engine.baseline import (
    BaselineStatus,
    Signal,
    active_fraction,
    build_baseline,
    mad,
    median,
    required_capacity,
    split_intervals,
)

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
PARAMS = {"target_buckets": 2, "gap_buckets": 5, "min_history": 30, "min_requests": 20}


def bucket(n, requests=100, latency=50.0, errors=0, status="observed", lost=False, full=True):
    seen = status == "observed"
    known = status != "unavailable"
    return Interval(
        start=START + timedelta(minutes=n),
        end=START + timedelta(minutes=n + 1),
        complete=True,
        fully_observed=full and not lost,
        status=status,
        telemetry_lost=lost,
        request_count=(requests if seen else 0) if known else None,
        latency_sum_ms=(requests * latency if seen else 0.0) if known else None,
        average_latency_ms=latency if seen else None,
        maximum_latency_ms=latency if seen else None,
        client_errors_4xx=0 if known else None,
        server_errors_5xx=(errors if seen else 0) if known else None,
    )


def window(reference, gap=5, targets=2):
    """Reference buckets followed by gap, target and open buckets with wild values."""
    tail = [
        bucket(len(reference) + n, requests=10_000, latency=9_999.0, errors=10_000)
        for n in range(gap + targets + 1)
    ]
    return [*reference, *tail]


def build(intervals, signal=Signal.LATENCY, **overrides):
    return build_baseline(intervals, signal, **{**PARAMS, **overrides})


def history(count=30, **kwargs):
    return [bucket(n, **kwargs) for n in range(count)]


# --- statistics ------------------------------------------------------------- #
def test_median_and_mad():
    assert median([3, 1, 2]) == 2
    assert median([4, 1, 3, 2]) == 2.5
    assert mad([1, 2, 3, 4, 100], 3) == 1
    assert mad([5, 5, 5], 5) == 0
    with pytest.raises(ValueError):
        median([])


# --- bucket selection ------------------------------------------------------- #
def test_split_excludes_gap_and_open_bucket():
    intervals = history(12)
    candidates, targets = split_intervals(intervals, 2, 5)
    assert candidates == tuple(intervals[:4])
    assert targets == tuple(intervals[9:11])


def test_split_at_small_capacity():
    assert split_intervals(history(2), 2, 5) == ((), ())
    candidates, targets = split_intervals(history(3), 2, 5)
    assert candidates == () and len(targets) == 2


@pytest.mark.parametrize("kwargs", [{"target_buckets": 0}, {"gap_buckets": -1},
                                    {"min_history": 0}, {"min_requests": 0}])
def test_invalid_parameters(kwargs):
    with pytest.raises(ValueError):
        build(window(history()), **kwargs)


# --- baseline values -------------------------------------------------------- #
@pytest.mark.parametrize("signal, center, spread", [
    (Signal.LATENCY, 50.0, 0.0),
    (Signal.ERRORS, 0.02, None),
    (Signal.VOLUME, 100.0, 0.0),
])
def test_values_ignore_gap_targets_and_open_bucket(signal, center, spread):
    result = build(window(history(errors=2)), signal)
    assert (result.status, result.samples) == (BaselineStatus.OK, 30)
    b = result.baseline
    assert (b.median, b.mad, b.samples) == (center, spread, 30)
    assert (b.first_start, b.last_end) == (START, START + timedelta(minutes=30))


def test_resists_outliers():
    reference = history(20) + [bucket(20 + n, latency=5_000.0) for n in range(10)]
    assert build(window(reference)).baseline.median == 50.0


# --- eligibility ------------------------------------------------------------ #
@pytest.mark.parametrize("signal", list(Signal))
@pytest.mark.parametrize("bad", [
    {"status": "no_events"},
    {"status": "unavailable"},
    {"lost": True},
    {"full": False},
])
def test_unusable_buckets_are_never_counted(signal, bad):
    result = build(window(history(29) + [bucket(29, **bad)]), signal)
    assert (result.status, result.samples, result.baseline) == (
        BaselineStatus.INSUFFICIENT_HISTORY, 29, None)


@pytest.mark.parametrize("signal, at_19", [
    (Signal.LATENCY, 29), (Signal.ERRORS, 29), (Signal.VOLUME, 30),
])
def test_min_requests_boundary(signal, at_19):
    assert build(window(history(29) + [bucket(29, requests=19)]), signal).samples == at_19
    assert build(window(history(29) + [bucket(29, requests=20)]), signal).samples == 30


# --- history and capacity boundaries ---------------------------------------- #
def test_history_boundary():
    unusable = bucket(0, status="unavailable")
    short = build(window([unusable, *history(29)]))
    assert short.status is BaselineStatus.INSUFFICIENT_HISTORY
    assert build(window([unusable, *history(30)])).status is BaselineStatus.OK


def test_capacity_boundary():
    assert required_capacity(30, 5, 2) == 38
    small = build(window(history(29)))  # 37 intervals, every candidate usable
    assert (small.status, small.samples) == (BaselineStatus.CAPACITY_TOO_SMALL, 29)
    assert build(window(history(30))).status is BaselineStatus.OK  # 38
    assert build(history(2)).status is BaselineStatus.CAPACITY_TOO_SMALL


# --- active fraction -------------------------------------------------------- #
def test_active_fraction():
    silent = [bucket(n, status="no_events") for n in range(10)]
    assert active_fraction([]) is None
    assert active_fraction(silent) is None
    assert active_fraction(history(9) + silent[:1]) == 1.0  # trailing silence ignored
    assert active_fraction(history(9) + silent[:1] + history(10)) == 0.95
    ignored = [bucket(0, status="unavailable", full=False), bucket(1, lost=True)]
    assert active_fraction(ignored + history(3)) == 1.0


# --- with the real collector ------------------------------------------------ #
class FakeClock:
    def __init__(self):
        self.now = 6030.0  # mid-bucket, so the first bucket is partial

    def __call__(self):
        return self.now


def feed(collector, app, latency, requests=20, env="production"):
    for _ in range(requests):
        collector.record(SimpleNamespace(
            application_id=app, environment=env, status_code=200, duration_ms=latency))


def test_first_baseline_at_exact_capacity():
    clock = FakeClock()
    collector = WindowedMetricsCollector(bucket_count=38, clock=clock)
    statuses = []
    for _ in range(39):
        feed(collector, "a", 10.0)
        statuses.append(build(collector.snapshot("a", "production").intervals).status)
        clock.now += 60
    # Index 38 is the first with 30 full reference buckets behind the gap and targets.
    assert set(statuses[:38]) == {BaselineStatus.INSUFFICIENT_HISTORY}
    assert statuses[38] is BaselineStatus.OK


def test_pairs_are_isolated():
    clock = FakeClock()
    collector = WindowedMetricsCollector(clock=clock)
    for _ in range(45):
        feed(collector, "a", 10.0)
        feed(collector, "b", 900.0)
        feed(collector, "a", 300.0, env="staging")
        clock.now += 60

    def center(app, env="production"):
        return build(collector.snapshot(app, env).intervals).baseline.median

    assert (center("a"), center("b"), center("a", "staging")) == (10.0, 900.0, 300.0)


# --- determinism and independence ------------------------------------------- #
@pytest.mark.parametrize("signal", list(Signal))
def test_identical_input_gives_identical_result(signal):
    intervals = window([bucket(n, requests=20 + n % 7, latency=40.0 + n % 11, errors=n % 3)
                        for n in range(50)])
    first = build(intervals, signal)
    assert all(build(list(intervals), signal) == first for _ in range(20))


def test_risk_engine_has_no_framework_dependencies():
    code = (
        "import sys, app.risk_engine.baseline\n"
        "banned = ('fastapi', 'starlette', 'pydantic', 'pymongo', 'app.config', 'app.main')\n"
        "print([m for m in banned if m in sys.modules])"
    )
    root = Path(__file__).resolve().parents[1]
    out = subprocess.run([sys.executable, "-c", code], cwd=root, check=True,
                         capture_output=True, text=True).stdout
    assert out.strip() == "[]"
