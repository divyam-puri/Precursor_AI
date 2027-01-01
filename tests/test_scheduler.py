"""Periodic assessment. No real sleeps: the wait and both clocks are injected."""
import asyncio
import logging
from types import SimpleNamespace

import pytest

from app.collector.windowed import WindowedMetricsCollector
from app.risk_engine.detector import DetectionState, DetectorPolicy
from app.services import scheduler as module
from app.services.assessment import assess_pair
from app.services.scheduler import AssessmentScheduler

POLICY = DetectorPolicy(gap_buckets=1, min_history=5, min_requests=5)
PAIRS = [("app-a", "production"), ("app-a", "staging"), ("app-b", "production")]


class Clock:
    def __init__(self):
        self.now = 60_000.0

    def __call__(self):
        return self.now


class FakeWait:
    """Blocks the loop until the test calls ``tick``."""

    def __init__(self):
        self.calls = []
        self._entered = asyncio.Queue()
        self._release = asyncio.Queue()

    async def __call__(self, seconds):
        self.calls.append(seconds)
        self._entered.put_nowait(None)
        await self._release.get()

    async def entered(self):
        await asyncio.wait_for(self._entered.get(), 5)  # guard against a hang

    def tick(self):
        self._release.put_nowait(None)


class Logs(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)

    def fields(self, event):
        return [r.fields for r in self.records if r.getMessage() == event]


@pytest.fixture()
def logs():
    logger = logging.getLogger("precursor.assessment")
    handler, level = Logs(), logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    yield handler
    logger.removeHandler(handler)
    logger.setLevel(level)


def record(collector, pair, status=200):
    collector.record(SimpleNamespace(
        application_id=pair[0], environment=pair[1], status_code=status, duration_ms=10.0))


def setup(pairs=PAIRS, bucket_count=120, **kwargs):
    clock = Clock()
    collector = WindowedMetricsCollector(bucket_count=bucket_count, clock=clock)
    for pair in pairs:
        record(collector, pair)
    return collector, clock, AssessmentScheduler(collector, POLICY, 60, **kwargs)


def spy(monkeypatch, fail=lambda pair: None):
    """Record assessed pairs; ``fail`` may return an exception to raise."""
    seen = []

    def wrapper(collector, policy, application_id, environment):
        pair = (application_id, environment)
        seen.append(pair)
        if error := fail(pair):
            raise error
        return assess_pair(collector, policy, *pair)

    monkeypatch.setattr(module, "assess_pair", wrapper)
    return seen


@pytest.mark.parametrize("interval", [0, -1, float("nan"), float("inf")])
def test_invalid_interval(interval):
    with pytest.raises(ValueError):
        AssessmentScheduler(WindowedMetricsCollector(), POLICY, interval)


def test_cycle_assesses_every_tracked_pair(logs):
    collector, _, scheduler = setup(timer=iter([1.0, 1.25]).__next__)
    summary = asyncio.run(scheduler.run_cycle())
    assert list(scheduler.latest) == PAIRS
    for pair in PAIRS:
        assert scheduler.latest[pair] == assess_pair(collector, POLICY, *pair)
    assert (summary.pairs, summary.failures, summary.duration_ms) == (3, 0, 250.0)
    assert summary.states["telemetry_unavailable"] == 3
    assert set(summary.states) == {state.value for state in DetectionState}
    assert logs.fields("assessment_cycle") == [
        {"pairs": 3, "states": dict(summary.states), "failures": 0, "duration_ms": 250.0}]
    assert "app-a" not in str(logs.records[0].__dict__)
    with pytest.raises(TypeError):
        scheduler.latest[PAIRS[0]] = None


def test_empty_collector_still_logs_a_summary(logs):
    _, _, scheduler = setup(pairs=[])
    assert asyncio.run(scheduler.run_cycle()).pairs == 0
    assert len(logs.fields("assessment_cycle")) == 1


def test_expired_pairs_drop_out():
    collector, clock, scheduler = setup(bucket_count=3)

    async def scenario():
        await scheduler.run_cycle()
        before = scheduler.latest
        clock.now += 180
        record(collector, PAIRS[0])
        await scheduler.run_cycle()
        assert list(before) == PAIRS  # an earlier view is unchanged
        assert list(scheduler.latest) == PAIRS[:1]

    asyncio.run(scenario())


def test_loop_waits_first_then_runs_one_cycle_per_interval(logs):
    async def scenario():
        wait = FakeWait()
        _, _, scheduler = setup(wait=wait)
        scheduler.start()
        scheduler.start()  # no second loop
        await wait.entered()
        assert wait.calls == [60] and not scheduler.latest
        for cycles in (1, 2):
            wait.tick()
            await wait.entered()
            assert len(logs.fields("assessment_cycle")) == cycles
        await scheduler.stop()
        assert wait.calls == [60, 60, 60] and not scheduler.running

    asyncio.run(scenario())


def test_overlapping_cycle_is_skipped(monkeypatch):
    seen = spy(monkeypatch)
    _, _, scheduler = setup()

    async def scenario():
        first, second = await asyncio.gather(scheduler.run_cycle(), scheduler.run_cycle())
        assert first.pairs == 3 and second is None
        assert seen == PAIRS
        assert (await scheduler.run_cycle()).pairs == 3  # the guard was released

    asyncio.run(scenario())


def test_yields_between_pairs_and_accepts_ingestion(monkeypatch):
    seen = spy(monkeypatch)
    collector, _, scheduler = setup()

    async def scenario():
        progress = []

        async def ingest():
            for _ in PAIRS:
                progress.append(len(seen))
                record(collector, PAIRS[0])
                await asyncio.sleep(0)

        await asyncio.gather(scheduler.run_cycle(), ingest())
        assert progress == [1, 2, 3]  # ran after each assessment, not after the cycle

    asyncio.run(scenario())
    assert collector.snapshot(*PAIRS[0]).intervals[-1].request_count == 4


def test_stop_during_a_cycle_discards_it(monkeypatch, logs):
    seen = spy(monkeypatch)

    async def scenario():
        wait = FakeWait()
        _, _, scheduler = setup(wait=wait)
        await scheduler.run_cycle()
        previous = scheduler.latest
        seen.clear()
        scheduler.start()
        await wait.entered()
        wait.tick()
        while not seen:
            await asyncio.sleep(0)
        await scheduler.stop()
        assert len(seen) < len(PAIRS)
        assert scheduler.latest is previous
        assert len(logs.fields("assessment_cycle")) == 1
        assert (await scheduler.run_cycle()).pairs == 3  # not left marked busy

    asyncio.run(scenario())


def test_stop_is_safe_to_repeat_and_loop_can_restart():
    async def scenario():
        wait = FakeWait()
        _, _, scheduler = setup(wait=wait)
        await scheduler.stop()  # never started
        for _ in range(2):
            scheduler.start()
            await wait.entered()
            await scheduler.stop()
            await scheduler.stop()
            assert not scheduler.running
        assert asyncio.all_tasks() == {asyncio.current_task()}

    asyncio.run(scenario())


def test_failed_pair_has_no_result_and_others_continue(monkeypatch, logs):
    failing = []
    spy(monkeypatch, lambda pair: RuntimeError(f"secret {pair}") if pair in failing else None)
    _, _, scheduler = setup()

    async def scenario():
        await scheduler.run_cycle()
        failing.append(PAIRS[1])
        return await scheduler.run_cycle()

    summary = asyncio.run(scenario())
    assert list(scheduler.latest) == [PAIRS[0], PAIRS[2]]  # no stale verdict
    assert (summary.pairs, summary.failures, sum(summary.states.values())) == (3, 1, 2)
    assert logs.fields("assessment_failed") == [
        {"stage": "assess_pair", "error_type": "RuntimeError", "total": 1}]
    everything = str([r.__dict__ for r in logs.records])
    assert "secret" not in everything and "app-a" not in everything


def test_failure_logs_are_throttled_per_type(monkeypatch, logs):
    errors = {PAIRS[0]: ValueError(), PAIRS[1]: KeyError()}
    spy(monkeypatch, errors.get)
    _, _, scheduler = setup(pairs=PAIRS[:2])

    async def scenario():
        for _ in range(200):
            await scheduler.run_cycle()

    asyncio.run(scenario())
    logged = [(f["error_type"], f["total"]) for f in logs.fields("assessment_failed")]
    assert logged == [(kind, n) for n in (1, 100, 200) for kind in ("ValueError", "KeyError")]


def test_listing_failure_clears_results_and_loop_survives(monkeypatch, logs):
    async def scenario():
        wait = FakeWait()
        collector, _, scheduler = setup(wait=wait)
        await scheduler.run_cycle()
        working = collector.pairs

        def broken():
            raise OSError("secret")

        monkeypatch.setattr(collector, "pairs", broken)
        scheduler.start()
        await wait.entered()
        wait.tick()
        await wait.entered()
        assert scheduler.running and not scheduler.latest
        assert len(logs.fields("assessment_cycle")) == 1  # the failed cycle did not complete
        monkeypatch.setattr(collector, "pairs", working)
        wait.tick()
        await wait.entered()
        assert list(scheduler.latest) == PAIRS
        await scheduler.stop()

    asyncio.run(scenario())
    assert logs.fields("assessment_failed") == [
        {"stage": "list_pairs", "error_type": "OSError", "total": 1}]
