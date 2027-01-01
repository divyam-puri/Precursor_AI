import os

import pytest

from app.config import ConfigurationError, Settings


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in list(os.environ):
        if name.startswith("PRECURSOR_"):
            monkeypatch.delenv(name)


def test_safe_defaults():
    settings = Settings.from_env()
    assert settings.storage_mode == "disabled"
    assert settings.mongodb_uri is None
    assert settings.retention_days == 30
    assert settings.max_aggregation_pairs == 1000
    assert settings.require_registration is False


def test_values_are_read(monkeypatch):
    monkeypatch.setenv("PRECURSOR_STORAGE_MODE", "Memory")
    monkeypatch.setenv("PRECURSOR_RETENTION_DAYS", "7")
    monkeypatch.setenv("PRECURSOR_MAX_AGGREGATION_PAIRS", "5")
    monkeypatch.setenv("PRECURSOR_REQUIRE_REGISTRATION", "true")
    monkeypatch.setenv("PRECURSOR_REGISTERED_APPLICATIONS", "a, b")
    settings = Settings.from_env()
    assert settings.storage_mode == "memory"
    assert (settings.retention_days, settings.max_aggregation_pairs) == (7, 5)
    assert settings.registered_applications == frozenset({"a", "b"})


@pytest.mark.parametrize(
    "name,value",
    [
        ("PRECURSOR_STORAGE_MODE", "redis"),
        ("PRECURSOR_STORAGE_MODE", "mongodb"),  # no URI
        ("PRECURSOR_RETENTION_DAYS", "0"),
        ("PRECURSOR_MONGODB_TIMEOUT_MS", "abc"),
        ("PRECURSOR_MAX_AGGREGATION_PAIRS", "0"),
        ("PRECURSOR_REQUIRE_REGISTRATION", "yes please"),
        ("PRECURSOR_REQUIRE_REGISTRATION", "true"),  # empty registry
    ],
)
def test_invalid_values_fail_fast(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ConfigurationError):
        Settings.from_env()


def test_uri_is_hidden_from_repr():
    settings = Settings(storage_mode="mongodb", mongodb_uri="mongodb://user:s3cret@host")
    assert "s3cret" not in repr(settings)


def test_ingestion_defaults():
    settings = Settings.from_env()
    assert settings.queue_capacity == 1000
    assert settings.drain_timeout_seconds == 5
    assert settings.memory_max_records == 10_000


def test_ingestion_values_are_read(monkeypatch):
    monkeypatch.setenv("PRECURSOR_QUEUE_CAPACITY", "10")
    monkeypatch.setenv("PRECURSOR_DRAIN_TIMEOUT_SECONDS", "2")
    monkeypatch.setenv("PRECURSOR_MEMORY_MAX_RECORDS", "20")
    settings = Settings.from_env()
    assert settings.queue_capacity == 10
    assert settings.drain_timeout_seconds == 2
    assert settings.memory_max_records == 20


@pytest.mark.parametrize(
    "name",
    [
        "PRECURSOR_QUEUE_CAPACITY",
        "PRECURSOR_DRAIN_TIMEOUT_SECONDS",
        "PRECURSOR_MEMORY_MAX_RECORDS",
    ],
)
def test_ingestion_bounds_must_be_positive(monkeypatch, name):
    monkeypatch.setenv(name, "0")
    with pytest.raises(ConfigurationError):
        Settings.from_env()


def test_assessment_interval_is_disabled_by_default():
    assert Settings().assessment_interval_seconds == 0
    assert Settings.from_env().assessment_interval_seconds == 0


@pytest.mark.parametrize("raw", ["0", "1", "60", "3600"])
def test_assessment_interval_is_read(monkeypatch, raw):
    monkeypatch.setenv("PRECURSOR_ASSESSMENT_INTERVAL_SECONDS", raw)
    assert Settings.from_env().assessment_interval_seconds == int(raw)


@pytest.mark.parametrize("raw", ["-1", "3601", "1.5", "60.0", "abc", ""])
def test_invalid_assessment_interval(monkeypatch, raw):
    monkeypatch.setenv("PRECURSOR_ASSESSMENT_INTERVAL_SECONDS", raw)
    with pytest.raises(ConfigurationError, match="PRECURSOR_ASSESSMENT_INTERVAL_SECONDS"):
        Settings.from_env()


@pytest.mark.parametrize("value", [-1, 3601])
def test_assessment_interval_is_bounded_when_built_directly(value):
    with pytest.raises(ConfigurationError):
        Settings(assessment_interval_seconds=value)
