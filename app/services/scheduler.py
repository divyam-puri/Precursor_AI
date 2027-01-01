"""Periodic assessment of every tracked (application_id, environment) pair.

One asyncio task runs a cycle, waits the interval, then runs the next. It
yields to the event loop between pairs. Only the latest completed cycle's
results are held, in memory. Each process sees only its own telemetry, so this
is meaningful with a single worker only. No framework code.
"""
from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

from app.collector.windowed import PairKey, WindowedMetricsCollector
from app.config import LOGGER_NAME, log_event
from app.risk_engine.detector import DetectionState, DetectorPolicy, PairAssessment
from app.services.assessment import assess_pair

logger = logging.getLogger(f"{LOGGER_NAME}.assessment")

LOG_EVERY = 100  # after the first, log every Nth failure of each kind


@dataclass(frozen=True)
class CycleSummary:
    pairs: int  # pairs listed at the start of the cycle
    states: Mapping[str, int]  # every detector state, including zero counts
    failures: int  # pairs that raised and so have no result
    duration_ms: float


class AssessmentScheduler:
    """Use from one event loop only. ``wait`` and ``timer`` exist for tests."""

    def __init__(
        self,
        collector: WindowedMetricsCollector,
        policy: DetectorPolicy,
        interval_seconds: float,
        *,
        wait: Callable[[float], Awaitable[object]] = asyncio.sleep,
        timer: Callable[[], float] = time.monotonic,
    ) -> None:
        if not math.isfinite(interval_seconds) or interval_seconds <= 0:
            raise ValueError("interval_seconds must be a finite number > 0")
        self._collector = collector
        self._policy = policy
        self._interval = interval_seconds
        self._wait = wait
        self._timer = timer
        self._task: asyncio.Task[None] | None = None
        self._in_cycle = False
        self._latest: Mapping[PairKey, PairAssessment] = MappingProxyType({})
        self._failure_counts: Counter[tuple[str, str]] = Counter()

    @property
    def latest(self) -> Mapping[PairKey, PairAssessment]:
        """Read-only results of the last cycle. Later cycles do not change it."""
        return self._latest

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    def start(self) -> None:
        """Start the loop; does nothing if it is already running."""
        if not self.running:
            self._task = asyncio.create_task(self._run(), name="precursor-assessment")

    async def stop(self) -> None:
        """Cancel the loop and wait for it. An unfinished cycle is discarded."""
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def _run(self) -> None:
        while True:
            await self._wait(self._interval)
            await self.run_cycle()

    async def run_cycle(self) -> CycleSummary | None:
        """Assess all tracked pairs once.

        None means no cycle completed: one was already in progress (the call is
        skipped, not queued) or the pairs could not be listed.
        """
        if self._in_cycle:
            return None
        self._in_cycle = True
        try:
            return await self._cycle()
        finally:
            self._in_cycle = False

    async def _cycle(self) -> CycleSummary | None:
        started = self._timer()
        try:
            pairs = self._collector.pairs()
        except Exception as exc:
            self._latest = MappingProxyType({})  # old verdicts would be stale
            self._log_failure("list_pairs", exc)
            return None

        results: dict[PairKey, PairAssessment] = {}
        failures = 0
        for pair in pairs:
            try:
                results[pair] = assess_pair(self._collector, self._policy, *pair)
            except Exception as exc:
                failures += 1
                self._log_failure("assess_pair", exc)
            await asyncio.sleep(0)  # let requests run; cancellation lands here

        self._latest = MappingProxyType(results)
        counts = Counter(result.state for result in results.values())
        summary = CycleSummary(
            pairs=len(pairs),
            states=MappingProxyType({state.value: counts[state] for state in DetectionState}),
            failures=failures,
            duration_ms=round((self._timer() - started) * 1000, 3),
        )
        log_event(
            logger,
            logging.INFO,
            "assessment_cycle",
            pairs=summary.pairs,
            states=dict(summary.states),
            failures=summary.failures,
            duration_ms=summary.duration_ms,
        )
        return summary

    def _log_failure(self, stage: str, exc: Exception) -> None:
        # Type only: an exception message could contain identifiers or data.
        error_type = type(exc).__name__
        self._failure_counts[stage, error_type] += 1
        total = self._failure_counts[stage, error_type]
        if total == 1 or total % LOG_EVERY == 0:
            log_event(
                logger,
                logging.ERROR,
                "assessment_failed",
                stage=stage,
                error_type=error_type,
                total=total,
            )
