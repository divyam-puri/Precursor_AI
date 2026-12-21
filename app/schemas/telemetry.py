"""Pydantic schemas for telemetry ingestion and the metrics summary."""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.config import get_settings

HTTPMethod = Literal["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]

MAX_DURATION_MS = 3_600_000  # 1 hour; anything larger is almost certainly a bad measurement
MAX_ROUTE_LENGTH = 256

_APPLICATION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_ENVIRONMENT_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
_ROUTE_FORBIDDEN_RE = re.compile(r"[\s\x00-\x1f\x7f]")


class TelemetryEvent(BaseModel):
    """One observed HTTP request, reported by a monitored application.

    Only request *metadata* is accepted. Unknown fields are rejected
    (``extra="forbid"``) so clients cannot send request bodies, headers,
    credentials or personal data by accident.
    """

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    application_id: str = Field(min_length=1, max_length=64, description="Reporting application, e.g. 'lignin-portal'.")
    timestamp: datetime = Field(description="When the request completed. Must include a timezone offset.")
    route: str = Field(
        min_length=1,
        max_length=MAX_ROUTE_LENGTH,
        description="Route template or path WITHOUT query string, e.g. '/api/samples/{sample_id}'.",
    )
    method: HTTPMethod
    status_code: int = Field(ge=100, le=599)
    duration_ms: float = Field(ge=0, le=MAX_DURATION_MS, allow_inf_nan=False)
    environment: str = Field(min_length=1, max_length=32, description="e.g. 'production', 'staging'.")

    @field_validator("application_id")
    @classmethod
    def _check_application_id(cls, value: str) -> str:
        if not _APPLICATION_ID_RE.match(value):
            raise ValueError(
                "application_id may contain only letters, digits, '.', '_' and '-', "
                "and must start with a letter or digit"
            )
        return value

    @field_validator("method", mode="before")
    @classmethod
    def _normalise_method(cls, value: object) -> object:
        return value.strip().upper() if isinstance(value, str) else value

    @field_validator("environment", mode="before")
    @classmethod
    def _normalise_environment(cls, value: object) -> object:
        return value.strip().lower() if isinstance(value, str) else value

    @field_validator("environment")
    @classmethod
    def _check_environment(cls, value: str) -> str:
        if not _ENVIRONMENT_RE.match(value):
            raise ValueError(
                "environment may contain only lowercase letters, digits, '_' and '-'"
            )
        return value

    @field_validator("route")
    @classmethod
    def _check_route(cls, value: str) -> str:
        if not value.startswith("/"):
            raise ValueError("route must start with '/'")
        if "?" in value or "#" in value:
            raise ValueError(
                "route must not contain a query string or fragment; send the path or route template only"
            )
        if _ROUTE_FORBIDDEN_RE.search(value):
            raise ValueError("route must not contain whitespace or control characters")
        return value

    @field_validator("timestamp")
    @classmethod
    def _check_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a timezone offset (e.g. 'Z' or '+00:00')")
        value = value.astimezone(timezone.utc)
        skew = timedelta(seconds=get_settings().max_future_skew_seconds)
        if value > datetime.now(timezone.utc) + skew:
            raise ValueError("timestamp must not be in the future")
        return value


# --------------------------------------------------------------------------- #
# Response models
# --------------------------------------------------------------------------- #
class TelemetryAccepted(BaseModel):
    status: Literal["accepted"] = "accepted"


class LatencySummary(BaseModel):
    average_ms: float | None = Field(description="Mean response time; null until an event is received.")
    maximum_ms: float | None = Field(description="Largest response time; null until an event is received.")


class ErrorSummary(BaseModel):
    client_errors_4xx: int
    server_errors_5xx: int
    total_errors: int = Field(description="4xx + 5xx responses.")
    error_rate: float | None = Field(description="total_errors / total_requests; null until an event is received.")


class TelemetrySummary(BaseModel):
    total_requests: int
    requests_by_status_code: dict[str, int]
    latency: LatencySummary
    errors: ErrorSummary
    collecting_since: datetime = Field(description="When this in-memory collector started (UTC).")
    last_event_received_at: datetime | None = Field(description="Server receive time of the latest event (UTC).")
    persistence: str = "in-memory only; all data resets when the service restarts"
