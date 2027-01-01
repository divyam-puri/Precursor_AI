import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.collector.windowed import PairSnapshot, WindowedMetricsCollector
from app.risk_engine.baseline import Signal
from app.risk_engine.detector import DetectionState as S
from app.risk_engine.detector import DetectorPolicy, assess
from test_baseline import bucket

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def snap(reference=None, targets=None, **target):
    """Reference, 5 gap buckets, targets (two alike unless given) and an open bucket."""
    reference = [bucket(n) for n in range(40)] if reference is None else reference
    targets = [target, target] if targets is None else targets
    tail = [{}] * 5 + list(targets) + [{}]
    intervals = [*reference, *(bucket(len(reference) + n, **kw) for n, kw in enumerate(tail))]
    return PairSnapshot("a", "production", NOW, NOW, tuple(intervals))


def run(snapshot=None, policy=DetectorPolicy(), **kwargs):
    return assess("a", "production", snapshot or snap(**kwargs), policy)


def signal(assessment, which):
    return next(s for s in assessment.signals if s.signal is which)


def refs(count=30, **kwargs):
    return [bucket(n, **kwargs) for n in range(count)]


def alternating(low, high, key):
    return [bucket(n, **{key: low if n % 2 else high}) for n in range(30)]


SEVERE = {"requests": 10, "errors": 5}
SILENT = {"status": "no_events"}
LOST = {"lost": True}
PARTIAL = {"full": False}
UNAVAILABLE = {"status": "unavailable", "full": False}
NO_HISTORY = [bucket(n, status="unavailable", full=False) for n in range(40)]


# --- every state ------------------------------------------------------------ #
@pytest.mark.parametrize("kwargs, state, code", [
    ({}, S.NORMAL, "all_signals_normal"),
    ({"latency": 500.0}, S.ANOMALY, "sustained_anomaly"),
    ({"reference": NO_HISTORY}, S.INSUFFICIENT_DATA, "insufficient_history"),
    (SILENT, S.NO_TRAFFIC, "no_events"),
    (LOST, S.TELEMETRY_LOSS, "telemetry_loss"),
    (UNAVAILABLE, S.TELEMETRY_UNAVAILABLE, "target_incomplete"),
])
def test_states(kwargs, state, code):
    result = run(**kwargs)
    assert (result.state, result.reason_code) == (state, code)
    assert result.reason and len(result.targets) == 2


def test_untracked_pair():
    result = assess("a", "production", None)
    assert (result.state, result.reason_code) == (S.TELEMETRY_UNAVAILABLE, "not_tracked")
    assert result.generated_at is None and result.targets == () and result.signals == ()


def test_snapshot_for_another_pair_is_rejected():
    with pytest.raises(ValueError):
        assess("b", "production", snap())


# --- precedence ------------------------------------------------------------- #
@pytest.mark.parametrize("first, second, state", [
    (SEVERE, {**SEVERE, "lost": True}, S.TELEMETRY_LOSS),
    (SEVERE, {**SEVERE, "full": False}, S.TELEMETRY_UNAVAILABLE),
    (SEVERE, UNAVAILABLE, S.TELEMETRY_UNAVAILABLE),
    (LOST, UNAVAILABLE, S.TELEMETRY_LOSS),
    (SILENT, LOST, S.TELEMETRY_LOSS),
    (SILENT, UNAVAILABLE, S.TELEMETRY_UNAVAILABLE),
])
def test_data_quality_precedence(first, second, state):
    for targets in ([first, second], [second, first]):
        result = run(targets=targets)
        assert result.state is state and result.signals == ()


def test_loss_preserves_partial_evidence():
    result = run(requests=10, errors=9, lost=True)
    assert [(t.request_count, t.server_errors_5xx, t.telemetry_lost) for t in result.targets] == [
        (10, 9, True)] * 2


def test_missing_data_is_never_reported_as_zero():
    for kwargs in (SILENT, UNAVAILABLE):
        target = run(**kwargs).targets[0]
        assert (target.request_count, target.server_errors_5xx, target.average_latency_ms) == (
            None, None, None)


def test_one_anomaly_outranks_insufficient_signals():
    result = run(requests=5, latency=50.0)  # traffic dropped, too few requests for the rest
    assert result.state is S.ANOMALY
    assert signal(result, Signal.VOLUME).rule_id == "volume_drop"
    assert signal(result, Signal.LATENCY).state is S.INSUFFICIENT_DATA


@pytest.mark.parametrize("requests, code", [(19, "low_request_count"), (20, None)])
def test_normal_requires_all_three_signals(requests, code):
    result = run(reference=refs(requests=25), requests=requests)
    assert signal(result, Signal.VOLUME).state is S.NORMAL
    assert result.state is (S.NORMAL if code is None else S.INSUFFICIENT_DATA)
    if code:
        assert signal(result, Signal.ERRORS).reason_code == code


def test_low_volume_history_is_not_normal():
    result = run(reference=refs(requests=19), requests=25)
    assert result.state is S.INSUFFICIENT_DATA
    assert signal(result, Signal.VOLUME).reason_code == "low_baseline_volume"


# --- severe 5xx -------------------------------------------------------------- #
@pytest.mark.parametrize("requests, errors, anomaly", [
    (10, 5, True), (8, 4, False), (11, 5, False), (5, 5, True),
])
def test_severe_boundaries_without_history(requests, errors, anomaly):
    result = run(reference=NO_HISTORY, requests=requests, errors=errors)
    errors_signal = signal(result, Signal.ERRORS)
    assert errors_signal.baseline is None
    assert errors_signal.state is (S.ANOMALY if anomaly else S.INSUFFICIENT_DATA)
    assert errors_signal.rule_id == ("error_severe" if anomaly else None)
    assert result.state is (S.ANOMALY if anomaly else S.INSUFFICIENT_DATA)


def test_severe_thresholds_are_configurable():
    policy = DetectorPolicy(error_severe_min_count=3, error_severe_rate=0.25)
    result = run(policy=policy, reference=NO_HISTORY, requests=12, errors=3)
    assert signal(result, Signal.ERRORS).rule_id == "error_severe"


def test_severe_works_when_capacity_is_too_small_for_a_baseline():
    result = run(reference=[], **SEVERE)
    assert signal(result, Signal.ERRORS).state is S.ANOMALY
    assert signal(result, Signal.LATENCY).reason_code == "window_capacity_too_small"


def test_severe_and_relative_buckets_combine():
    result = run(targets=[SEVERE, {"errors": 20}])
    errors_signal = signal(result, Signal.ERRORS)
    assert errors_signal.rule_id == "error_relative"
    assert [c.matched_rules for c in errors_signal.checks] == [("error_severe",), ("error_relative",)]


# --- relative error boundaries ----------------------------------------------- #
@pytest.mark.parametrize("reference_errors, requests, errors, breach", [
    (0, 100, 6, True),   # floor 0.01 plus delta 0.05, inclusive
    (0, 100, 5, False),
    (0, 40, 5, True),    # minimum error count
    (0, 40, 4, False),
    (20, 100, 32, True),  # three sigma exceeds the minimum delta
    (20, 100, 31, False),
])
def test_relative_error_boundaries(reference_errors, requests, errors, breach):
    result = run(reference=refs(errors=reference_errors), requests=requests, errors=errors)
    assert (signal(result, Signal.ERRORS).rule_id == "error_relative") is breach


# --- latency boundaries ------------------------------------------------------ #
@pytest.mark.parametrize("reference, latency, breach", [
    (refs(latency=50.0), 150.0, True),      # minimum delta, inclusive
    (refs(latency=50.0), 149.9, False),
    (refs(latency=1000.0), 1500.0, True),   # minimum ratio, inclusive
    (refs(latency=1000.0), 1499.0, False),
    (alternating(900.0, 1100.0, "latency"), 1000 + 3.5 * 148.26, False),  # z is strict
    (alternating(900.0, 1100.0, "latency"), 1519.0, True),
])
def test_latency_boundaries(reference, latency, breach):
    result = run(reference=reference, latency=latency)
    assert (signal(result, Signal.LATENCY).state is S.ANOMALY) is breach


# --- volume boundaries ------------------------------------------------------- #
@pytest.mark.parametrize("reference, requests, rule", [
    (refs(), 200, "volume_spike"),
    (refs(), 199, None),
    (refs(), 50, "volume_drop"),
    (refs(), 51, None),
    (alternating(80, 120, "requests"), 219, "volume_spike"),  # z binds
    (alternating(80, 120, "requests"), 218, None),
    (refs(requests=20), 40, "volume_spike"),  # baseline exactly at the minimum
    (refs(requests=20), 2, "volume_drop"),
    (refs(requests=20), 3, None),
])
def test_volume_boundaries(reference, requests, rule):
    assert signal(run(reference=reference, requests=requests), Signal.VOLUME).rule_id == rule


@pytest.mark.parametrize("active, rule", [(36, "volume_drop"), (35, None)])
def test_drop_requires_steady_traffic(active, rule):
    reference = refs(40 - active, **SILENT) + refs(active)
    volume = signal(run(reference=reference, requests=10), Signal.VOLUME)
    assert volume.rule_id == rule
    if rule is None:
        assert "intermittent" in volume.reason


# --- suppressed volume drops are always stated ------------------------------- #
INTERMITTENT = refs(10, **SILENT) + refs(30)  # active fraction 0.75
NOT_EVALUATED = "volume drops were not evaluated"
NOT_HEALTHY = "not evidence that the application or traffic is healthy"


@pytest.mark.parametrize("targets, state", [
    ([{"requests": 30}] * 2, S.NORMAL),            # below the median
    ([{}] * 2, S.NORMAL),                          # at the median
    ([{"requests": 300}] * 2, S.ANOMALY),          # spikes are still judged
    ([{"requests": 300}, {}], S.INSUFFICIENT_DATA),  # pending
    ([{"requests": 5}] * 2, S.INSUFFICIENT_DATA),
    ([{}, SILENT], S.INSUFFICIENT_DATA),
])
def test_suppressed_drops_are_stated_in_both_reasons(targets, state):
    result = run(reference=INTERMITTENT, targets=targets)
    assert result.state is state
    for reason in (result.reason, signal(result, Signal.VOLUME).reason):
        assert NOT_EVALUATED in reason and NOT_HEALTHY in reason
    assert "all three signals are within thresholds" not in result.reason
    assert NOT_EVALUATED not in signal(result, Signal.LATENCY).reason


@pytest.mark.parametrize("reference", [
    refs(4, **SILENT) + refs(36),  # exactly at the threshold: drops are judged
    refs(40),
    refs(29),                      # no baseline: a different reason applies
    refs(10, **SILENT) + refs(30, requests=19),  # low volume: a different reason applies
])
def test_no_suppression_note_when_it_does_not_apply(reference):
    result = run(reference=reference)
    assert NOT_EVALUATED not in result.reason
    assert NOT_EVALUATED not in signal(result, Signal.VOLUME).reason


# --- sustained breaches ------------------------------------------------------ #
@pytest.mark.parametrize("which, breach", [
    (Signal.LATENCY, {"latency": 500.0}),
    (Signal.ERRORS, {"errors": 20}),
    (Signal.VOLUME, {"requests": 300}),
])
def test_partial_breach_is_pending(which, breach):
    for targets in ([breach, {}], [{}, breach]):
        result = run(targets=targets)
        assessed = signal(result, which)
        assert (assessed.state, assessed.breach_pending, assessed.rule_id) == (
            S.INSUFFICIENT_DATA, True, None)
        assert assessed.reason_code == "breach_pending"
        assert result.state is S.INSUFFICIENT_DATA
    sustained = signal(run(targets=[breach, breach]), which)
    assert (sustained.state, sustained.breach_pending) == (S.ANOMALY, False)


def test_opposite_volume_breaches_are_not_sustained():
    volume = signal(run(targets=[{"requests": 300}, {"requests": 20}]), Signal.VOLUME)
    assert volume.rule_id is None and volume.breach_pending
    assert volume.state is S.INSUFFICIENT_DATA


def test_silent_and_active_targets_cannot_be_judged():
    result = run(targets=[SEVERE, SILENT])
    assert (result.state, result.reason_code) == (S.INSUFFICIENT_DATA, "silent_target_bucket")
    assert all(s.state is S.INSUFFICIENT_DATA for s in result.signals)
    assert signal(result, Signal.ERRORS).breach_pending


# --- a pending breach is never normal ---------------------------------------- #
# 100 requests keep the other two signals normal, so only the breach blocks NORMAL.
SINGLE_BREACHES = [
    pytest.param(Signal.ERRORS, {"errors": 50}, "error_severe", id="severe-5xx"),
    pytest.param(Signal.LATENCY, {"latency": 500.0}, "latency_high", id="latency"),
    pytest.param(Signal.VOLUME, {"requests": 300}, "volume_spike", id="volume-spike"),
    pytest.param(Signal.VOLUME, {"requests": 20}, "volume_drop", id="volume-drop"),
]


@pytest.mark.parametrize("which, breach, rule", SINGLE_BREACHES)
@pytest.mark.parametrize("position", [0, 1])
def test_single_breach_is_never_normal_and_stays_visible(which, breach, rule, position):
    targets = [{}, {}]
    targets[position] = breach
    result = run(targets=targets)
    assert (result.state, result.reason_code) == (S.INSUFFICIENT_DATA, "breach_pending")
    assert f"breach pending in: {which.value}" in result.reason
    assessed = signal(result, which)
    assert (assessed.state, assessed.breach_pending, assessed.rule_id) == (
        S.INSUFFICIENT_DATA, True, None)
    assert rule in assessed.checks[position].matched_rules
    assert assessed.checks[1 - position].matched_rules == ()
    assert assessed.checks[position].value is not None
    assert assessed.checks[position].threshold is not None
    assert all(s.state is S.NORMAL for s in result.signals if s.signal is not which)


@pytest.mark.parametrize("which, breach, rule", SINGLE_BREACHES)
def test_sustained_breach_is_anomaly(which, breach, rule):
    result = run(targets=[breach, breach])
    assessed = signal(result, which)
    assert result.state is S.ANOMALY
    assert (assessed.state, assessed.rule_id, assessed.breach_pending) == (S.ANOMALY, rule, False)


def test_single_severe_bucket_without_history_keeps_both_facts():
    result = run(reference=NO_HISTORY, targets=[{"errors": 50}, {}])
    errors_signal = signal(result, Signal.ERRORS)
    assert (result.state, result.reason_code) == (S.INSUFFICIENT_DATA, "insufficient_history")
    assert errors_signal.breach_pending and "pending" in errors_signal.reason
    assert "breach pending in: errors" in result.reason


# --- silence ----------------------------------------------------------------- #
@pytest.mark.parametrize("reference, expected", [
    (refs(40), True),
    (refs(40, requests=19), False),
    (refs(5, **SILENT) + refs(35), False),
    (refs(29), None),
])
def test_unexpected_silence(reference, expected):
    result = run(reference=reference, **SILENT)
    assert result.state is S.NO_TRAFFIC and result.unexpected_silence is expected


# --- history, capacity and the real collector -------------------------------- #
class FakeClock:
    now = 6030.0  # mid-bucket, so the first bucket is partial

    def __call__(self):
        return self.now


def feed(collector, app="a", latency=10.0, status=200, requests=20, env="production"):
    for _ in range(requests):
        collector.record(SimpleNamespace(
            application_id=app, environment=env, status_code=status, duration_ms=latency))


def real(bucket_count=120):
    clock = FakeClock()
    return WindowedMetricsCollector(bucket_count=bucket_count, clock=clock), clock


def now(collector, app="a", env="production"):
    return assess(app, env, collector.snapshot(app, env))


@pytest.mark.parametrize("count", [1, 3, 38, 120])
def test_snapshot_length_is_the_configured_capacity_from_startup(count):
    collector, _ = real(count)
    feed(collector)
    assert len(collector.snapshot("a", "production").intervals) == count


@pytest.mark.parametrize("count, code", [
    (2, "window_capacity_too_small"),  # cannot hold the targets
    (3, "window_capacity_too_small"),
    (37, "window_capacity_too_small"),
    (38, "all_signals_normal"),
])
def test_capacity_boundaries(count, code):
    collector, clock = real(count)
    for _ in range(60):
        feed(collector)
        clock.now += 60
    assert now(collector).reason_code == code


def test_early_history_is_distinct_from_small_capacity():
    collector, clock = real()
    for _ in range(4):
        feed(collector)
        clock.now += 60
    assert now(collector).reason_code == "insufficient_history"


def test_severe_errors_during_warm_up():
    collector, clock = real()
    states = []
    for _ in range(4):
        feed(collector, status=500)
        states.append(now(collector).state)
        clock.now += 60
    # The first target pair without the partial bucket is available in the 4th bucket.
    assert states == [S.TELEMETRY_UNAVAILABLE] * 3 + [S.ANOMALY]


def test_silence_through_expiry():
    collector, clock = real()
    for _ in range(125):
        feed(collector)
        clock.now += 60
    seen = {}
    for silent in range(121):  # number of complete silent buckets
        result = now(collector)
        seen[silent] = (result.reason_code, result.unexpected_silence)
        clock.now += 60
    assert seen[0][0] == "all_signals_normal"
    assert seen[1][0] == "silent_target_bucket"
    assert all(seen[n] == ("no_events", True) for n in range(2, 90))
    assert all(seen[n] == ("no_events", None) for n in range(90, 119))
    assert seen[119] == seen[120] == ("not_tracked", None)


def test_long_incident_becomes_the_baseline():
    """Documented limitation of a stateless baseline."""
    reference = refs(10) + refs(30, latency=500.0)
    assert run(reference=reference, latency=500.0).state is S.NORMAL


def test_pairs_are_isolated():
    collector, clock = real()
    keys = [("a", "production"), ("b", "production"), ("a", "staging")]
    for minute in range(50):
        for app, env in keys:
            bad = app == "b" and minute >= 47
            feed(collector, app, 900.0 if bad else 10.0, env=env)
        if minute == 48:
            collector.mark_loss("a", "staging")
        clock.now += 60
    assert [now(collector, *key).state for key in keys] == [S.NORMAL, S.ANOMALY, S.TELEMETRY_LOSS]


# --- determinism, policy and independence ------------------------------------ #
@pytest.mark.parametrize("kwargs", [
    {}, {"latency": 500.0}, SEVERE, SILENT, LOST, UNAVAILABLE, {"reference": NO_HISTORY},
])
def test_identical_input_gives_identical_result(kwargs):
    snapshot = snap(**kwargs)
    first = run(snapshot)
    assert all(run(snapshot) == first for _ in range(20))
    assert run(snap(**kwargs)) == first


INTEGER_FIELDS = [
    "target_buckets", "gap_buckets", "min_history", "min_requests",
    "error_min_count", "error_severe_min_count",
]


@pytest.mark.parametrize("name", INTEGER_FIELDS)
@pytest.mark.parametrize("value", [1.5, 2.0, True, False, "5", None])
def test_integer_fields_reject_other_types(name, value):
    with pytest.raises(ValueError, match=f"{name} must be an integer"):
        DetectorPolicy(**{name: value})


@pytest.mark.parametrize("name", INTEGER_FIELDS)
def test_integer_fields_accept_integers(name):
    assert getattr(DetectorPolicy(**{name: 7}), name) == 7


@pytest.mark.parametrize("bad", [
    {"target_buckets": 0}, {"gap_buckets": -1}, {"min_history": 4}, {"min_requests": 0},
    {"error_min_count": 0}, {"error_severe_min_count": 0}, {"error_severe_rate": 1.1},
    {"error_min_delta": 0}, {"min_active_fraction": 0}, {"latency_z": 0},
    {"latency_min_ratio": 0.9}, {"latency_min_delta_ms": -1}, {"volume_z": float("nan")},
    {"volume_spike_ratio": 1}, {"volume_drop_ratio": 1},
])
def test_invalid_policy(bad):
    with pytest.raises(ValueError):
        DetectorPolicy(**bad)


def test_detector_has_no_framework_dependencies():
    code = (
        "import sys, app.risk_engine.detector\n"
        "banned = ('fastapi', 'starlette', 'pydantic', 'pymongo', 'app.config', 'app.main')\n"
        "print([m for m in banned if m in sys.modules])"
    )
    root = Path(__file__).resolve().parents[1]
    out = subprocess.run([sys.executable, "-c", code], cwd=root, check=True,
                         capture_output=True, text=True).stdout
    assert out.strip() == "[]"
