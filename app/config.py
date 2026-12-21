"""Runtime configuration and structured-logging setup for PRECURSOR AI.

All configuration comes from environment variables prefixed with ``PRECURSOR_``.
Invalid values fail fast at startup with a ``ConfigurationError``.
"""
from __future__ import annotations

import json
import logging
import os
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
from typing import Any

APP_NAME = "precursor-ai"
APP_VERSION = "0.1.0"
LOGGER_NAME = "precursor"

VALID_LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
VALID_LOG_FORMATS = ("json", "text")


class ConfigurationError(ValueError):
    """Raised when an environment variable holds an invalid value."""


@dataclass(frozen=True)
class Settings:
    log_level: str = "INFO"
    log_format: str = "json"
    # How far in the future (seconds) an event timestamp may be, to tolerate clock skew.
    max_future_skew_seconds: int = 300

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

        return cls(log_level=log_level, log_format=log_format, max_future_skew_seconds=skew)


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
