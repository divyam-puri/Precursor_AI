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
