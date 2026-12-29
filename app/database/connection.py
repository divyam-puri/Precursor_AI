"""Telemetry storage: the record, the storage interface and its implementations.

The ingestion service depends only on ``TelemetryStorage``; it never imports
PyMongo. Records carry an explicit allow-list of fields, so route information
cannot be persisted by accident.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Protocol

from pymongo import AsyncMongoClient
from pymongo.errors import (
    ConnectionFailure,
    ExecutionTimeout,
    PyMongoError,
    ServerSelectionTimeoutError,
    WriteConcernError,
)

from app.config import LOGGER_NAME, ConfigurationError, Settings, log_event
from app.schemas.telemetry import TelemetryEvent

logger = logging.getLogger(f"{LOGGER_NAME}.storage")

COLLECTION_NAME = "telemetry_events"
TTL_INDEX_NAME = "receive_time_ttl"
INDEX_RETRY_SECONDS = 5.0
# PyMongo's close() can wait on an unresponsive server, so it is time-limited. If the
# limit is hit, driver-managed tasks may stay alive until the process exits.
CLOSE_TIMEOUT_SECONDS = 3.0


@dataclass(frozen=True)
class TelemetryRecord:
    """The only telemetry fields that are ever persisted."""

    application_id: str
    environment: str
    timestamp: datetime
    method: str
    status_code: int
    duration_ms: float
    receive_time: datetime

    @classmethod
    def from_event(cls, event: TelemetryEvent) -> "TelemetryRecord":
        return cls(
            application_id=event.application_id,
            environment=event.environment,
            timestamp=event.timestamp,
            method=event.method,
            status_code=event.status_code,
            duration_ms=event.duration_ms,
            receive_time=datetime.now(timezone.utc),
        )

    def to_document(self) -> dict[str, Any]:
        return asdict(self)


class WriteOutcome(Enum):
    STORED = "stored"  # the storage confirmed the write
    FAILED = "failed"  # known not stored
    UNCERTAIN = "uncertain"  # may or may not have been stored


@dataclass(frozen=True)
class WriteResult:
    outcome: WriteOutcome
    error_type: str | None = None  # exception class name only, never its message


class TelemetryStorage(Protocol):
    async def start(self) -> None:
        """Begin any initialisation. Must not block on an unavailable backend."""

    async def wait_ready(self) -> bool:
        """True if writes are allowed. Sends no telemetry."""

    async def write(self, record: TelemetryRecord) -> WriteResult:
        """Attempt one write, once."""

    async def close(self) -> None:
        """Release resources and stop any owned tasks."""


class MemoryStorage:
    """Keeps the newest ``max_records`` records; the oldest are evicted first.

    Not thread-safe: there is no lock. Use it only from the event loop that owns
    it. Cross-thread access, including reading ``records`` from another thread,
    is unsupported.
    """

    def __init__(self, max_records: int = 10_000) -> None:
        if max_records < 1:
            raise ValueError("max_records must be >= 1")
        self._records: deque[TelemetryRecord] = deque(maxlen=max_records)

    @property
    def records(self) -> list[TelemetryRecord]:
        return list(self._records)

    async def start(self) -> None:
        pass

    async def wait_ready(self) -> bool:
        return True

    async def write(self, record: TelemetryRecord) -> WriteResult:
        self._records.append(record)
        return WriteResult(WriteOutcome.STORED)

    async def close(self) -> None:
        pass


def classify_write_error(exc: Exception) -> WriteOutcome:
    """Decide whether a failed write is known lost or may have reached MongoDB."""
    # Order matters: these subclass the broader types checked below.
    if isinstance(exc, ServerSelectionTimeoutError):
        return WriteOutcome.FAILED  # no server was selected, so nothing was sent
    if isinstance(exc, (WriteConcernError, ExecutionTimeout, ConnectionFailure)):
        return WriteOutcome.UNCERTAIN
    if isinstance(exc, PyMongoError):
        return WriteOutcome.UNCERTAIN if exc.timeout else WriteOutcome.FAILED
    if type(exc).__module__.startswith("bson"):
        return WriteOutcome.FAILED  # could not be encoded
    return WriteOutcome.UNCERTAIN  # unknown: never overstate what we know


class MongoStorage:
    """MongoDB storage that writes nothing until the TTL index is confirmed."""

    def __init__(
        self,
        uri: str,
        database: str,
        *,
        timeout_ms: int,
        retention_days: int,
        index_retry_seconds: float = INDEX_RETRY_SECONDS,
        close_timeout_seconds: float = CLOSE_TIMEOUT_SECONDS,
        client_factory: Callable[..., Any] = AsyncMongoClient,
    ) -> None:
        try:
            self._client = client_factory(
                uri,
                serverSelectionTimeoutMS=timeout_ms,
                connectTimeoutMS=timeout_ms,
                timeoutMS=timeout_ms,
                retryWrites=False,  # PyMongo retries writes by default
                w="majority",  # overrides any w=0 in the URI
                tz_aware=True,
            )
            self._collection = self._client[database][COLLECTION_NAME]
        except Exception as exc:
            # "from None": the original message may contain the URI.
            raise ConfigurationError(
                f"Invalid MongoDB configuration ({type(exc).__name__})"
            ) from None
        self._expire_after_seconds = retention_days * 86_400
        self._index_retry_seconds = index_retry_seconds
        self._close_timeout = close_timeout_seconds
        self._ready = False
        self._closing = False
        # Kept so an unfinished close stays referenced.
        self._client_close_task: asyncio.Future[None] | None = None
        self._first_attempt = asyncio.Event()
        self._index_task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._index_task is None and not self._closing:
            self._index_task = asyncio.create_task(
                self._ensure_index(), name="precursor-ttl-index"
            )
            # Runs however the task ends, even if cancelled before it first ran.
            self._index_task.add_done_callback(self._on_index_task_done)

    async def _ensure_index(self) -> None:
        """Try until the index exists, at most once per retry interval."""
        while not self._ready and not self._closing:
            try:
                await self._collection.create_index(
                    "receive_time",
                    name=TTL_INDEX_NAME,
                    expireAfterSeconds=self._expire_after_seconds,
                )
                self._ready = True
                log_event(logger, logging.INFO, "ttl_index_confirmed")
            except asyncio.CancelledError:
                raise  # shutdown, not an index failure
            except Exception as exc:
                # During close, an error may be how the driver reports the interruption.
                if not self._closing:
                    log_event(
                        logger,
                        logging.WARNING,
                        "ttl_index_unavailable",
                        error_type=type(exc).__name__,
                    )
            finally:
                self._first_attempt.set()
            if not self._ready and not self._closing:
                await asyncio.sleep(self._index_retry_seconds)

    def _on_index_task_done(self, task: asyncio.Task[None]) -> None:
        self._first_attempt.set()  # release waiters
        if task.cancelled():
            return
        error = task.exception()  # retrieved, so asyncio never logs its message
        if error is not None:
            log_event(
                logger,
                logging.ERROR,
                "ttl_index_task_failed",
                error_type=type(error).__name__,
            )

    async def wait_ready(self) -> bool:
        # Only the first attempt is awaited; later events never wait for a retry.
        task = self._index_task
        if task is None or self._closing:
            return False
        if not task.done():
            await self._first_attempt.wait()
        return self._ready and not self._closing

    async def write(self, record: TelemetryRecord) -> WriteResult:
        if not self._ready or self._closing:
            return WriteResult(WriteOutcome.FAILED, "StorageNotReady")
        try:
            result = await self._collection.insert_one(record.to_document())
        except Exception as exc:
            return WriteResult(classify_write_error(exc), type(exc).__name__)
        if not result.acknowledged:
            return WriteResult(WriteOutcome.UNCERTAIN, "Unacknowledged")
        return WriteResult(WriteOutcome.STORED)

    async def close(self) -> None:
        """Stop the index task and close the client, waiting a limited time.

        The limits are best effort, not a hard guarantee: they cannot interrupt
        code that blocks the event loop, and a task that ignores cancellation is
        abandoned still running. If this call is cancelled, cancellation
        propagates and the client may be left partly closed.
        """
        first_call = not self._closing
        self._closing = True
        self._first_attempt.set()  # release waiters
        task = self._index_task
        try:
            if task is not None:
                if first_call:  # a second cancel would interrupt its cleanup
                    task.cancel()
                # Unlike awaiting the task, wait() returns at the timeout.
                done, _ = await asyncio.wait({task}, timeout=self._close_timeout)
                if not done:
                    self._log_close_failure("TimeoutError")
        finally:
            # Still attempted if close() is cancelled while stopping the index task.
            await self._close_client()

    async def _close_client(self) -> None:
        closing = self._client_close_task
        if closing is None:
            # One attempt only: every close() call shares it, even after it finishes.
            closing = asyncio.ensure_future(self._client.close())
            self._client_close_task = closing
            closing.add_done_callback(self._on_client_close_done)
        try:
            done, _ = await asyncio.wait({closing}, timeout=self._close_timeout)
            if not done:
                self._log_close_failure("TimeoutError")
                closing.cancel()
                # Give the cancellation a limited time to finish.
                await asyncio.wait({closing}, timeout=self._close_timeout)
        except asyncio.CancelledError:
            closing.cancel()
            raise

    def _on_client_close_done(self, closing: asyncio.Future[None]) -> None:
        if not closing.cancelled() and (error := closing.exception()) is not None:
            self._log_close_failure(type(error).__name__)

    def _log_close_failure(self, error_type: str) -> None:
        log_event(logger, logging.WARNING, "storage_close_failed", error_type=error_type)


def create_storage(settings: Settings) -> TelemetryStorage | None:
    """Build the configured storage, or None when storage is disabled."""
    if settings.storage_mode == "memory":
        return MemoryStorage(settings.memory_max_records)
    if settings.storage_mode == "mongodb":
        assert settings.mongodb_uri  # guaranteed by Settings validation
        return MongoStorage(
            settings.mongodb_uri,
            settings.mongodb_database,
            timeout_ms=settings.mongodb_timeout_ms,
            retention_days=settings.retention_days,
        )
    return None
