"""Runtime configuration and structured-logging setup for PRECURSOR AI.

All configuration comes from environment variables prefixed with ``PRECURSOR_``.
Invalid values fail fast at startup with a ``ConfigurationError``.
"""
from __future__ import annotations

import json
import logging
import os
import sys
from dataclasses import dataclass, field, fields
from datetime import datetime, timezone
from functools import lru_cache
from typing import Any

from app.risk_engine.detector import DetectorPolicy

APP_NAME = "precursor-ai"
APP_VERSION = "0.1.0"
LOGGER_NAME = "precursor"

VALID_LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
VALID_LOG_FORMATS = ("json", "text")
VALID_STORAGE_MODES = ("disabled", "memory", "mongodb")


class ConfigurationError(ValueError):
    """Raised when an environment variable holds an invalid value."""


def _env_int(name: str, default: int, minimum: int) -> int:
    raw = os.getenv(name, str(default))
    try:
        value = int(raw)
    except ValueError as exc:
        raise ConfigurationError(f"{name} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ConfigurationError(f"{name} must be >= {minimum}")
    return value


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name, str(default)).strip().lower()
    if raw not in ("true", "false", "1", "0"):
        raise ConfigurationError(f"{name} must be true, false, 1 or 0")
    return raw in ("true", "1")


def _detector_from_env() -> DetectorPolicy:
    """Build the detector policy from ``PRECURSOR_DETECT_<FIELD NAME>`` variables.

    Unset variables keep the policy's own default. Whether the window is large
    enough is not checked here: the detector reports that in its result, so a
    small window never stops startup or ingestion.
    """
    values: dict[str, Any] = {}
    for item in fields(DetectorPolicy):
        name = f"PRECURSOR_DETECT_{item.name.upper()}"
        raw = os.getenv(name)
        if raw is None:
            continue
        kind = type(item.default)  # int or float
        try:
            values[item.name] = kind(raw)
        except ValueError as exc:
            expected = "an integer" if kind is int else "a number"
            raise ConfigurationError(f"{name} must be {expected}, got {raw!r}") from exc
    try:
        return DetectorPolicy(**values)
    except ValueError as exc:  # the message starts with the field name
        field_name, _, problem = str(exc).partition(" ")
        raise ConfigurationError(f"PRECURSOR_DETECT_{field_name.upper()} {problem}") from exc


@dataclass(frozen=True)
class Settings:
    log_level: str = "INFO"
    log_format: str = "json"
    # How far in the future (seconds) an event timestamp may be, to tolerate clock skew.
    max_future_skew_seconds: int = 300
    storage_mode: str = "disabled"
    # repr=False: the URI may hold credentials and must never reach logs.
    mongodb_uri: str | None = field(default=None, repr=False)
    mongodb_database: str = "precursor"
    mongodb_timeout_ms: int = 1000
    retention_days: int = 30
    max_aggregation_pairs: int = 1000
    # Stage 2 ingestion pipeline bounds.
    queue_capacity: int = 1000
    drain_timeout_seconds: int = 5
    memory_max_records: int = 10_000
    require_registration: bool = False
    registered_applications: frozenset[str] = frozenset()
    # Time-windowed metrics.
    window_bucket_seconds: int = 60
    window_bucket_count: int = 120
    # Anomaly detection thresholds (used by app.services.assessment; no API).
    detector: DetectorPolicy = field(default_factory=DetectorPolicy)
    # Periodic assessment; 0 disables it. Single worker only: each process sees its own telemetry.
    assessment_interval_seconds: int = 0

    def __post_init__(self) -> None:
        if not 1 <= self.window_bucket_seconds <= 3600:
            raise ConfigurationError("PRECURSOR_WINDOW_BUCKET_SECONDS must be 1 to 3600")
        if not 1 <= self.window_bucket_count <= 1440:
            raise ConfigurationError("PRECURSOR_WINDOW_BUCKET_COUNT must be 1 to 1440")
        if not 0 <= self.assessment_interval_seconds <= 3600:
            raise ConfigurationError("PRECURSOR_ASSESSMENT_INTERVAL_SECONDS must be 0 to 3600")
        if self.storage_mode not in VALID_STORAGE_MODES:
            raise ConfigurationError(
                f"PRECURSOR_STORAGE_MODE must be one of {VALID_STORAGE_MODES}"
            )
        if self.storage_mode == "mongodb" and not self.mongodb_uri:
            raise ConfigurationError("PRECURSOR_MONGODB_URI is required in mongodb mode")
        if self.require_registration and not self.registered_applications:
            raise ConfigurationError(
                "PRECURSOR_REGISTERED_APPLICATIONS is required when registration is enforced"
            )

    @classmethod
    def from_env(cls) -> "Settings":
        log_level = os.getenv("PRECURSOR_LOG_LEVEL", cls.log_level).strip().upper()
        if log_level not in VALID_LOG_LEVELS:
            raise ConfigurationError(
                f"PRECURSOR_LOG_LEVEL must be one of {VALID_LOG_LEVELS}, got {log_level!r}"
            )

        log_format = os.getenv("PRECURSOR_LOG_FORMAT", cls.log_format).strip().lower()
        if log_format not in VALID_LOG_FORMATS:
            raise ConfigurationError(
                f"PRECURSOR_LOG_FORMAT must be one of {VALID_LOG_FORMATS}, got {log_format!r}"
            )

        raw_skew = os.getenv(
            "PRECURSOR_MAX_FUTURE_SKEW_SECONDS", str(cls.max_future_skew_seconds)
        )
        try:
            skew = int(raw_skew)
        except ValueError as exc:
            raise ConfigurationError(
                f"PRECURSOR_MAX_FUTURE_SKEW_SECONDS must be an integer, got {raw_skew!r}"
            ) from exc
        if skew < 0:
            raise ConfigurationError("PRECURSOR_MAX_FUTURE_SKEW_SECONDS must be >= 0")

        apps = os.getenv("PRECURSOR_REGISTERED_APPLICATIONS", "")
        return cls(
            log_level=log_level,
            log_format=log_format,
            max_future_skew_seconds=skew,
            storage_mode=os.getenv("PRECURSOR_STORAGE_MODE", cls.storage_mode).strip().lower(),
            mongodb_uri=os.getenv("PRECURSOR_MONGODB_URI", "").strip() or None,
            mongodb_database=os.getenv("PRECURSOR_MONGODB_DATABASE", "").strip()
            or cls.mongodb_database,
            mongodb_timeout_ms=_env_int(
                "PRECURSOR_MONGODB_TIMEOUT_MS", cls.mongodb_timeout_ms, 1
            ),
            retention_days=_env_int("PRECURSOR_RETENTION_DAYS", cls.retention_days, 1),
            max_aggregation_pairs=_env_int(
                "PRECURSOR_MAX_AGGREGATION_PAIRS", cls.max_aggregation_pairs, 1
            ),
            queue_capacity=_env_int("PRECURSOR_QUEUE_CAPACITY", cls.queue_capacity, 1),
            drain_timeout_seconds=_env_int(
                "PRECURSOR_DRAIN_TIMEOUT_SECONDS", cls.drain_timeout_seconds, 1
            ),
            memory_max_records=_env_int(
                "PRECURSOR_MEMORY_MAX_RECORDS", cls.memory_max_records, 1
            ),
            require_registration=_env_bool("PRECURSOR_REQUIRE_REGISTRATION", False),
            registered_applications=frozenset(a.strip() for a in apps.split(",") if a.strip()),
            window_bucket_seconds=_env_int(
                "PRECURSOR_WINDOW_BUCKET_SECONDS", cls.window_bucket_seconds, 1
            ),
            window_bucket_count=_env_int(
                "PRECURSOR_WINDOW_BUCKET_COUNT", cls.window_bucket_count, 1
            ),
            detector=_detector_from_env(),
            assessment_interval_seconds=_env_int(
                "PRECURSOR_ASSESSMENT_INTERVAL_SECONDS", cls.assessment_interval_seconds, 0
            ),
        )


@lru_cache
def get_settings() -> Settings:
    """Return the process-wide settings (read from the environment once)."""
    return Settings.from_env()


# --------------------------------------------------------------------------- #
# Structured logging
# --------------------------------------------------------------------------- #
class JsonFormatter(logging.Formatter):
    """Render log records as one JSON object per line."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "event": record.getMessage(),
        }
        payload.update(getattr(record, "fields", {}))
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


class TextFormatter(logging.Formatter):
    """Human-friendly ``key=value`` format for local development."""

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat()
        fields = " ".join(f"{k}={v}" for k, v in getattr(record, "fields", {}).items())
        line = f"{ts} {record.levelname} {record.name} {record.getMessage()} {fields}".rstrip()
        if record.exc_info:
            line += "\n" + self.formatException(record.exc_info)
        return line


def configure_logging(settings: Settings) -> logging.Logger:
    """Configure the ``precursor`` logger. Safe to call more than once."""
    logger = logging.getLogger(LOGGER_NAME)
    logger.setLevel(settings.log_level)
    logger.propagate = False

    for handler in list(logger.handlers):
        if getattr(handler, "_precursor_handler", False):
            logger.removeHandler(handler)

    handler = logging.StreamHandler(sys.stdout)
    handler._precursor_handler = True  # type: ignore[attr-defined]
    handler.setFormatter(JsonFormatter() if settings.log_format == "json" else TextFormatter())
    logger.addHandler(handler)
    return logger


def log_event(
    logger: logging.Logger,
    level: int,
    event: str,
    *,
    exc_info: BaseException | None = None,
    **fields: Any,
) -> None:
    """Emit a structured log record. ``fields`` become top-level JSON keys.

    Callers must only pass non-sensitive fields (never bodies, tokens or query strings).
    """
    logger.log(level, event, extra={"fields": fields}, exc_info=exc_info)
