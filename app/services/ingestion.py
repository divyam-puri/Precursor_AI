"""Bounded background ingestion: submit without waiting, one worker writes.

The queue is in memory, so queued events are lost if the process crashes.
``submit`` must be called from the event loop that ran ``start``.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass

from app.config import LOGGER_NAME, log_event
from app.database.connection import TelemetryRecord, TelemetryStorage, WriteOutcome
from app.schemas.telemetry import TelemetryEvent

logger = logging.getLogger(f"{LOGGER_NAME}.ingestion")

LOG_EVERY = 100  # after the first, log every Nth problem of each kind


@dataclass(frozen=True)
class IngestionCounters:
    stored: int = 0
    failed: int = 0
    uncertain: int = 0
    dropped: int = 0


class IngestionService:
    """Feeds a storage implementation from a bounded queue.

    With ``storage=None`` (disabled mode) there is no queue or worker, and
    nothing is counted.
    """

    def __init__(
        self,
        storage: TelemetryStorage | None,
        *,
        queue_capacity: int = 1000,
        drain_timeout_seconds: float = 5.0,
    ) -> None:
        if queue_capacity < 1:
            raise ValueError("queue_capacity must be >= 1")
        self._storage = storage
        self._capacity = queue_capacity
        self._drain_timeout = drain_timeout_seconds
        self._queue: asyncio.Queue[TelemetryRecord] | None = None
        self._worker: asyncio.Task[None] | None = None
        self._accepting = False
        self._aborting = False
        self._stopped = False
        self._counts = {"stored": 0, "failed": 0, "uncertain": 0, "dropped": 0}

    @property
    def counters(self) -> IngestionCounters:
        return IngestionCounters(**self._counts)

    @property
    def running(self) -> bool:
        return self._worker is not None and not self._worker.done()

    async def start(self) -> None:
        if self._stopped:
            raise RuntimeError("a stopped IngestionService cannot be restarted")
        if self._storage is None or self._worker is not None:
            return
        await self._storage.start()
        self._queue = asyncio.Queue(maxsize=self._capacity)
        self._worker = asyncio.create_task(self._run(), name="precursor-ingestion")
        self._accepting = True

    @property
    def enabled(self) -> bool:
        """True when storage is configured, even if intake is closed."""
        return self._storage is not None

    def submit(self, event: TelemetryEvent) -> bool:
        """Queue an event without waiting. True means queued, not stored."""
        if self._storage is None:
            return False
        # A dead worker would never drain the queue, so it must not accept events.
        if not self._accepting or self._queue is None or not self.running:
            self._count("dropped", "NotAccepting")
            return False
        try:
            self._queue.put_nowait(TelemetryRecord.from_event(event))
        except asyncio.QueueFull:
            self._count("dropped", "QueueFull")
            return False
        return True

    async def stop(self) -> None:
        """Stop intake, drain within the timeout, then stop the worker and storage."""
        if self._stopped:
            return
        self._stopped = True
        self._accepting = False
        if self._worker is None or self._queue is None:
            return
        try:
            await asyncio.wait_for(self._queue.join(), self._drain_timeout)
        except asyncio.TimeoutError:
            log_event(logger, logging.WARNING, "ingestion_drain_timeout")
        finally:
            # Runs even if stop() itself is cancelled, so no task is left behind.
            self._aborting = True
            while not self._queue.empty():
                self._queue.get_nowait()
                self._queue.task_done()
                self._count("dropped", "ShutdownDrainExpired")
            self._worker.cancel()
            await asyncio.gather(self._worker, return_exceptions=True)
            await self._storage.close()
            log_event(logger, logging.INFO, "ingestion_stopped", **self._counts)

    async def _run(self) -> None:
        assert self._queue is not None
        while not self._aborting:
            record = await self._queue.get()
            try:
                await self._store(record)
            finally:
                self._queue.task_done()

    async def _store(self, record: TelemetryRecord) -> None:
        assert self._storage is not None
        sending = False
        try:
            if not await self._storage.wait_ready():
                self._count("failed", "StorageNotReady")
                return
            sending = True
            result = await self._storage.write(record)  # exactly one attempt
        except asyncio.CancelledError:
            # Interrupted by shutdown: uncertain only if the write had begun.
            self._count("uncertain" if sending else "dropped", "ShutdownCancelled")
            raise
        except Exception as exc:
            self._count("uncertain" if sending else "failed", type(exc).__name__)
            return
        if result.outcome is WriteOutcome.STORED:
            self._counts["stored"] += 1
        else:
            self._count(result.outcome.value, result.error_type)

    def _count(self, kind: str, error_type: str | None) -> None:
        self._counts[kind] += 1
        total = self._counts[kind]
        if total == 1 or total % LOG_EVERY == 0:
            log_event(
                logger,
                logging.WARNING,
                f"telemetry_{kind}",
                error_type=error_type,
                total=total,
            )
