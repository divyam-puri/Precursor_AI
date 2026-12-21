from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from app.config import ConfigurationError, Settings
from app.schemas.telemetry import TelemetryEvent

VALID = dict(
    application_id="lignin-portal",
    timestamp="2026-01-01T10:00:00+05:30",
    route="/api/x",
    method="get",
    status_code=200,
    duration_ms=1.5,
    environment="Production",
)


def test_timestamp_is_normalised_to_utc():
    event = TelemetryEvent(**VALID)
    assert event.timestamp == datetime(2026, 1, 1, 4, 30, tzinfo=timezone.utc)
    assert event.timestamp.utcoffset().total_seconds() == 0
    assert event.method == "GET"
    assert event.environment == "production"


def test_extra_fields_forbidden():
    with pytest.raises(ValidationError):
        TelemetryEvent(**VALID, password="x")


def test_settings_defaults(monkeypatch):
    for name in ("PRECURSOR_LOG_LEVEL", "PRECURSOR_LOG_FORMAT", "PRECURSOR_MAX_FUTURE_SKEW_SECONDS"):
        monkeypatch.delenv(name, raising=False)
    settings = Settings.from_env()
    assert (settings.log_level, settings.log_format, settings.max_future_skew_seconds) == ("INFO", "json", 300)


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("PRECURSOR_LOG_LEVEL", "debug")
    monkeypatch.setenv("PRECURSOR_LOG_FORMAT", "TEXT")
    monkeypatch.setenv("PRECURSOR_MAX_FUTURE_SKEW_SECONDS", "10")
    settings = Settings.from_env()
    assert (settings.log_level, settings.log_format, settings.max_future_skew_seconds) == ("DEBUG", "text", 10)


@pytest.mark.parametrize(
    "name,value",
    [
        ("PRECURSOR_LOG_LEVEL", "LOUD"),
        ("PRECURSOR_LOG_FORMAT", "xml"),
        ("PRECURSOR_MAX_FUTURE_SKEW_SECONDS", "abc"),
        ("PRECURSOR_MAX_FUTURE_SKEW_SECONDS", "-1"),
    ],
)
def test_invalid_settings_fail_fast(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ConfigurationError):
        Settings.from_env()
