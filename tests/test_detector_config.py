"""PRECURSOR_DETECT_* configuration: mapping, validation and capacity handling."""
import os
import re
from dataclasses import fields
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app.collector.windowed import WindowedMetricsCollector
from app.config import ConfigurationError, Settings, get_settings
from app.main import create_app
from app.risk_engine.baseline import Signal
from app.risk_engine.detector import DetectionState, DetectorPolicy, assess

ROOT = Path(__file__).resolve().parents[1]

# field: (documented default, a different valid value)
EXPECTED = {
    "target_buckets": (2, 3),
    "gap_buckets": (5, 7),
    "min_history": (30, 12),
    "min_requests": (20, 8),
    "latency_z": (3.5, 2.5),
    "latency_min_delta_ms": (100.0, 250.0),
    "latency_min_ratio": (1.5, 2.25),
    "error_min_count": (5, 9),
    "error_min_delta": (0.05, 0.1),
    "error_severe_min_count": (5, 4),
    "error_severe_rate": (0.50, 0.75),
    "volume_z": (4.0, 6.0),
    "volume_spike_ratio": (2.0, 3.0),
    "volume_drop_ratio": (0.5, 0.25),
    "min_active_fraction": (0.90, 0.6),
}
INTEGERS = [name for name, (default, _) in EXPECTED.items() if type(default) is int]


def env(name):
    return f"PRECURSOR_DETECT_{name.upper()}"


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch):
    """No PRECURSOR_ variable or cached settings from outside the test can leak in."""
    for name in list(os.environ):
        if name.startswith("PRECURSOR_"):
            monkeypatch.delenv(name)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


# --- mapping and values ------------------------------------------------------ #
def test_there_are_exactly_the_15_documented_fields():
    assert len(EXPECTED) == 15
    assert [f.name for f in fields(DetectorPolicy)] == list(EXPECTED)


def test_defaults():
    policy = Settings.from_env().detector
    assert policy == Settings().detector == DetectorPolicy()
    assert {n: getattr(policy, n) for n in EXPECTED} == {n: d for n, (d, _) in EXPECTED.items()}


@pytest.mark.parametrize("name", EXPECTED)
def test_each_variable_sets_only_its_field(monkeypatch, name):
    custom = EXPECTED[name][1]
    monkeypatch.setenv(env(name), str(custom))
    policy = Settings.from_env().detector
    assert getattr(policy, name) == custom and type(getattr(policy, name)) is type(custom)
    for other, (default, _) in EXPECTED.items():
        if other != name:
            assert getattr(policy, other) == default


def test_all_variables_together(monkeypatch):
    for name, (_, custom) in EXPECTED.items():
        monkeypatch.setenv(env(name), str(custom))
    assert Settings.from_env().detector == DetectorPolicy(
        **{name: custom for name, (_, custom) in EXPECTED.items()})


# --- invalid values ---------------------------------------------------------- #
def rejected(monkeypatch, name, raw):
    monkeypatch.setenv(env(name), raw)
    with pytest.raises(ConfigurationError, match=env(name)):
        Settings.from_env()


@pytest.mark.parametrize("name", INTEGERS)
@pytest.mark.parametrize("raw", ["1.5", "2.0", "True", "abc", ""])
def test_invalid_integers(monkeypatch, name, raw):
    rejected(monkeypatch, name, raw)


@pytest.mark.parametrize("name", [n for n in EXPECTED if n not in INTEGERS])
@pytest.mark.parametrize("raw", ["abc", "", "True", "1,5"])
def test_invalid_numbers(monkeypatch, name, raw):
    rejected(monkeypatch, name, raw)


@pytest.mark.parametrize("name", EXPECTED)
@pytest.mark.parametrize("raw", ["nan", "inf", "-inf"])
def test_non_finite_values(monkeypatch, name, raw):
    rejected(monkeypatch, name, raw)


@pytest.mark.parametrize("name, raw", [
    ("target_buckets", "1"), ("gap_buckets", "0"), ("min_history", "5"), ("min_requests", "1"),
    ("latency_z", "0.001"), ("latency_min_delta_ms", "0"), ("latency_min_ratio", "1"),
    ("error_min_count", "1"), ("error_min_delta", "1"), ("error_severe_min_count", "1"),
    ("error_severe_rate", "1"), ("volume_z", "0.001"), ("volume_spike_ratio", "1.001"),
    ("volume_drop_ratio", "0.001"), ("volume_drop_ratio", "0.999"), ("min_active_fraction", "1"),
])
def test_boundary_values_accepted(monkeypatch, name, raw):
    monkeypatch.setenv(env(name), raw)
    assert getattr(Settings.from_env().detector, name) == float(raw)


@pytest.mark.parametrize("name, raw", [
    ("target_buckets", "0"), ("gap_buckets", "-1"), ("min_history", "4"), ("min_requests", "0"),
    ("latency_z", "0"), ("latency_min_delta_ms", "-0.001"), ("latency_min_ratio", "0.999"),
    ("error_min_count", "0"), ("error_min_delta", "0"), ("error_min_delta", "1.001"),
    ("error_severe_min_count", "0"), ("error_severe_rate", "0"), ("error_severe_rate", "1.001"),
    ("volume_z", "0"), ("volume_spike_ratio", "1"), ("volume_drop_ratio", "0"),
    ("volume_drop_ratio", "1"), ("min_active_fraction", "0"), ("min_active_fraction", "1.001"),
])
def test_boundary_values_rejected(monkeypatch, name, raw):
    rejected(monkeypatch, name, raw)


# --- insufficient window capacity --------------------------------------------- #
def errors_after(bucket_count, policy, status=500):
    now = [6030.0]
    windows = WindowedMetricsCollector(bucket_count=bucket_count, clock=lambda: now[0])
    for _ in range(5):
        for _ in range(10):
            windows.record(SimpleNamespace(
                application_id="a", environment="p", status_code=status, duration_ms=1.0))
        result = assess("a", "p", windows.snapshot("a", "p"), policy)
        now[0] += 60
    return result


@pytest.mark.parametrize("count", [1, 2, 3, 37])
def test_small_window_does_not_prevent_startup_or_ingestion(monkeypatch, make_event, count):
    monkeypatch.setenv("PRECURSOR_WINDOW_BUCKET_COUNT", str(count))
    settings = Settings.from_env()
    with TestClient(create_app(settings)) as client:
        response = client.post("/api/v1/telemetry", json=make_event())
    assert (response.status_code, response.json()) == (202, {"status": "accepted"})


@pytest.mark.parametrize("count", [3, 37])
def test_severe_errors_work_without_baseline_capacity(monkeypatch, count):
    monkeypatch.setenv("PRECURSOR_WINDOW_BUCKET_COUNT", str(count))
    settings = Settings.from_env()
    result = errors_after(settings.window_bucket_count, settings.detector)
    errors = next(s for s in result.signals if s.signal is Signal.ERRORS)
    assert result.state is DetectionState.ANOMALY
    assert (errors.rule_id, errors.baseline) == ("error_severe", None)


@pytest.mark.parametrize("count", [1, 2])
def test_window_without_room_for_targets_reports_capacity(count):
    result = errors_after(count, Settings().detector)
    assert (result.state, result.reason_code) == (
        DetectionState.INSUFFICIENT_DATA, "window_capacity_too_small")


def test_small_window_without_severe_errors_is_not_normal():
    result = errors_after(37, Settings().detector, status=200)
    assert (result.state, result.reason_code) == (
        DetectionState.INSUFFICIENT_DATA, "window_capacity_too_small")


# --- documentation stays in step ----------------------------------------------- #
def test_env_example_matches_defaults():
    text = (ROOT / ".env.example").read_text(encoding="utf-8")
    found = re.findall(r"^PRECURSOR_DETECT_(\w+)=(\S+)$", text, re.M)
    assert sorted(name.lower() for name, _ in found) == sorted(EXPECTED)
    assert all(float(value) == EXPECTED[name.lower()][0] for name, value in found)


def test_readme_matches_defaults():
    text = (ROOT / "README.md").read_text(encoding="utf-8")
    for name, (default, _) in EXPECTED.items():
        row = re.search(rf"^\| `{name.upper()}` \| `([^`]+)` \|", text, re.M)
        assert row and float(row.group(1)) == default, name
