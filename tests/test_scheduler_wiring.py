"""AssessmentScheduler in the application lifespan. No real interval is ever waited for."""
import asyncio
import functools
import logging
from datetime import datetime, timezone

import httpx
import pytest

from app import main
from app.config import Settings
from app.services import scheduler as scheduler_module
from app.services.scheduler import AssessmentScheduler

ENABLED = Settings(assessment_interval_seconds=60, storage_mode="memory")


class Logs(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)

    def events(self):
        return [r.getMessage() for r in self.records]


@pytest.fixture()
def logs():
    logger, handler = logging.getLogger("precursor.app"), Logs()
    logger.addHandler(handler)
    yield handler
    logger.removeHandler(handler)


@pytest.fixture()
def created(monkeypatch):
    """Every scheduler the application builds, with its constructor arguments."""
    built = []

    class Spy(AssessmentScheduler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            built.append((self, args))

    monkeypatch.setattr(main, "AssessmentScheduler", Spy)
    return built


def lifespan(app):
    return app.router.lifespan_context(app)


def scheduler_tasks():
    return [t for t in asyncio.all_tasks() if t.get_name() == "precursor-assessment"]


def watch_ingestion_stop(monkeypatch):
    """At each ingestion stop, record how many scheduler tasks were still alive."""
    alive = []
    original = main.IngestionService.stop

    async def stop(self):
        alive.append(len([t for t in scheduler_tasks() if not t.done()]))
        await original(self)

    monkeypatch.setattr(main.IngestionService, "stop", stop)
    return alive


def test_disabled_creates_nothing(created, logs):
    async def scenario():
        app = main.create_app(Settings())
        async with lifespan(app):
            assert app.state.assessment_scheduler is None
            assert app.state.ingestion is not None
            assert not scheduler_tasks()

    asyncio.run(scenario())
    assert not created
    assert not [e for e in logs.events() if e.startswith("assessment_")]


def test_enabled_runs_one_scheduler_and_stops_it_before_ingestion(created, logs, monkeypatch):
    alive = watch_ingestion_stop(monkeypatch)

    async def scenario():
        app = main.create_app(ENABLED)
        assert not created  # nothing before the lifespan
        async with lifespan(app):
            [(scheduler, args)] = created
            assert args[0] is app.state.windowed
            assert args[1] is app.state.detector_policy
            assert args[2] == 60
            assert app.state.assessment_scheduler is scheduler
            assert scheduler.running and len(scheduler_tasks()) == 1
        assert not scheduler.running and not scheduler_tasks()

    asyncio.run(scenario())
    assert alive == [0]
    assert "assessment_scheduler_started" in logs.events()
    assert "assessment_scheduler_not_running" not in logs.events()


def test_each_lifespan_gets_a_new_scheduler(created):
    async def scenario():
        app = main.create_app(ENABLED)
        for _ in range(2):
            async with lifespan(app):
                pass
        assert not scheduler_tasks()

    asyncio.run(scenario())
    assert len(created) == 2 and created[0][0] is not created[1][0]


def test_error_during_serving_still_stops_both(created, monkeypatch):
    alive = watch_ingestion_stop(monkeypatch)

    async def scenario():
        with pytest.raises(RuntimeError, match="boom"):
            async with lifespan(main.create_app(ENABLED)):
                raise RuntimeError("boom")
        assert not scheduler_tasks()

    asyncio.run(scenario())
    assert alive == [0]


def test_start_failure_leaves_ingestion_running(monkeypatch, logs):
    def broken(self):
        raise RuntimeError("secret")

    monkeypatch.setattr(AssessmentScheduler, "start", broken)

    async def scenario():
        app = main.create_app(ENABLED)
        async with lifespan(app):
            assert app.state.assessment_scheduler is None
            assert app.state.ingestion.running

    asyncio.run(scenario())
    [record] = [r for r in logs.records if r.getMessage() == "assessment_scheduler_start_failed"]
    assert record.fields == {"error_type": "RuntimeError"}


def test_stop_failure_does_not_block_shutdown(monkeypatch, logs):
    alive = watch_ingestion_stop(monkeypatch)
    original = AssessmentScheduler.stop

    async def broken(self):
        await original(self)
        raise RuntimeError("secret")

    monkeypatch.setattr(AssessmentScheduler, "stop", broken)

    async def scenario():
        async with lifespan(main.create_app(ENABLED)):
            pass

    asyncio.run(scenario())
    assert alive == [0]
    assert "assessment_scheduler_stop_failed" in logs.events()


def test_dead_loop_is_reported_at_shutdown(monkeypatch, logs):
    async def broken(self):
        raise RuntimeError("secret")

    monkeypatch.setattr(AssessmentScheduler, "_run", broken)

    async def scenario():
        app = main.create_app(ENABLED)
        async with lifespan(app):
            await asyncio.sleep(0)
            assert not app.state.assessment_scheduler.running

    asyncio.run(scenario())
    assert "assessment_scheduler_not_running" in logs.events()


def test_failing_assessment_does_not_affect_ingestion(monkeypatch):
    def broken(*args):
        raise RuntimeError("secret")

    monkeypatch.setattr(scheduler_module, "assess_pair", broken)

    async def scenario():
        tick, waiting = asyncio.Queue(), asyncio.Queue()

        async def wait(_):
            waiting.put_nowait(None)
            await tick.get()

        monkeypatch.setattr(
            main, "AssessmentScheduler", functools.partial(AssessmentScheduler, wait=wait)
        )
        app = main.create_app(ENABLED)
        event = {
            "application_id": "lignin-portal",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "route": "/api/lignin/samples/{sample_id}",
            "method": "GET",
            "status_code": 200,
            "duration_ms": 1.0,
            "environment": "production",
        }
        transport = httpx.ASGITransport(app=app)
        async with lifespan(app):
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                await asyncio.wait_for(waiting.get(), 5)
                assert (await client.post("/api/v1/telemetry", json=event)).status_code == 202
                tick.put_nowait(None)
                await asyncio.wait_for(waiting.get(), 5)  # the failing cycle has finished
                assert app.state.assessment_scheduler.running
                assert (await client.post("/api/v1/telemetry", json=event)).status_code == 202
        assert app.state.ingestion.counters.stored == 2

    asyncio.run(scenario())
