import asyncio
import logging
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.database.connection import MemoryStorage, WriteOutcome, WriteResult
from app.main import create_app
from app.schemas.telemetry import TelemetryEvent
from app.services.ingestion import IngestionCounters, IngestionService

ROUTE = "/private/route/{id}"


def make_event():
    return TelemetryEvent(
        application_id="app-a",
        timestamp=datetime.now(timezone.utc),
        route=ROUTE,
        method="GET",
        status_code=200,
        duration_ms=1.0,
        environment="test",
    )


class FakeStorage:
    def __init__(self, result=WriteResult(WriteOutcome.STORED), *, error=None,
                 hang=False, ready=True, never_ready=False):
        self.result, self.error = result, error
        self.hang, self.ready, self.never_ready = hang, ready, never_ready
        self.writes = 0
        self.closed = False

    async def start(self):
        pass

    async def wait_ready(self):
        if self.never_ready:
            await asyncio.Event().wait()
        return self.ready

    async def write(self, record):
        self.writes += 1
        if self.hang:
            await asyncio.Event().wait()
        if self.error:
            raise self.error
        return self.result

    async def close(self):
        self.closed = True


async def run(storage, events=1, **kwargs):
    service = IngestionService(storage, **kwargs)
    await service.start()
    for _ in range(events):
        service.submit(make_event())
    await service.stop()
    assert asyncio.all_tasks() == {asyncio.current_task()}
    return service


@pytest.mark.parametrize(
    "storage,expected",
    [
        (FakeStorage(), IngestionCounters(stored=3)),
        (FakeStorage(WriteResult(WriteOutcome.FAILED, "X")), IngestionCounters(failed=3)),
        (FakeStorage(WriteResult(WriteOutcome.UNCERTAIN, "X")), IngestionCounters(uncertain=3)),
        (FakeStorage(error=RuntimeError("x")), IngestionCounters(uncertain=3)),
    ],
    ids=["stored", "failed", "uncertain", "raises"],
)
def test_outcomes_are_counted_without_retries(storage, expected):
    service = asyncio.run(run(storage, events=3))
    assert service.counters == expected
    assert storage.writes == 3
    assert storage.closed


def test_not_ready_storage_is_never_written():
    storage = FakeStorage(ready=False)
    service = asyncio.run(run(storage, events=2))
    assert storage.writes == 0
    assert service.counters == IngestionCounters(failed=2)


def test_submit_does_not_wait_and_full_queue_drops():
    async def scenario():
        storage = FakeStorage(hang=True)
        service = IngestionService(storage, queue_capacity=2, drain_timeout_seconds=0.05)
        await service.start()
        # No await between submits, so the worker cannot consume anything yet.
        assert [service.submit(make_event()) for _ in range(5)] == [True, True, False, False, False]
        assert storage.writes == 0
        await service.stop()
        return service

    # 3 rejected when full, 1 still queued at expiry, 1 write in flight.
    assert asyncio.run(scenario()).counters == IngestionCounters(uncertain=1, dropped=4)


def test_drain_expiry_accounts_for_every_event():
    storage = FakeStorage(hang=True)
    service = asyncio.run(run(storage, events=4, drain_timeout_seconds=0.05))
    assert service.counters == IngestionCounters(uncertain=1, dropped=3)
    assert storage.closed and not service.running


def test_cancel_before_write_counts_as_dropped():
    storage = FakeStorage(never_ready=True)
    service = asyncio.run(run(storage, events=2, drain_timeout_seconds=0.05))
    assert storage.writes == 0
    assert service.counters == IngestionCounters(dropped=2)


def test_cancelled_shutdown_still_stops_the_worker():
    async def scenario():
        storage = FakeStorage(hang=True)
        service = IngestionService(storage, drain_timeout_seconds=60)
        await service.start()
        service.submit(make_event())
        stopping = asyncio.create_task(service.stop())
        await asyncio.sleep(0.02)
        stopping.cancel()
        await asyncio.gather(stopping, return_exceptions=True)
        assert not service.running and storage.closed

    asyncio.run(scenario())


def test_storage_that_swallows_cancellation_does_not_hang_shutdown():
    class Swallows(FakeStorage):
        async def write(self, record):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                return WriteResult(WriteOutcome.UNCERTAIN, "Swallowed")

    async def scenario():
        await asyncio.wait_for(run(Swallows(), drain_timeout_seconds=0.05), 2)

    asyncio.run(scenario())


def test_submit_after_stop_is_dropped():
    async def scenario():
        service = await run(FakeStorage(), events=0)
        assert service.submit(make_event()) is False
        await service.stop()  # idempotent
        assert service.counters == IngestionCounters(dropped=1)

    asyncio.run(scenario())


def test_disabled_mode_has_no_worker_and_counts_nothing():
    async def scenario():
        service = IngestionService(None)
        await service.start()
        assert service.submit(make_event()) is False
        assert not service.running
        await service.stop()
        assert service.counters == IngestionCounters()

    asyncio.run(scenario())


def test_memory_records_contain_no_route():
    async def scenario():
        storage = MemoryStorage()
        await run(storage, events=2)
        assert len(storage.records) == 2
        assert ROUTE not in repr(storage.records)

    asyncio.run(scenario())


def test_app_lifespan_runs_pipeline_and_post_submits(make_event):
    app = create_app(Settings(storage_mode="memory"))
    with TestClient(app) as client:
        assert app.state.ingestion.running
        assert client.post("/api/v1/telemetry", json=make_event()).status_code == 202
    assert not app.state.ingestion.running
    assert app.state.ingestion.counters == IngestionCounters(stored=1)


def test_app_default_is_disabled():
    app = create_app(Settings())
    with TestClient(app):
        assert not app.state.ingestion.running


def test_accepted_log_has_no_route(make_event):
    class ListHandler(logging.Handler):
        lines: list[str] = []

        def emit(self, record):
            self.lines.append(f"{record.getMessage()} {getattr(record, 'fields', {})}")

    app = create_app(Settings())
    handler = ListHandler()
    logging.getLogger("precursor").addHandler(handler)
    try:
        TestClient(app).post("/api/v1/telemetry", json=make_event(route="/private/route/42"))
    finally:
        logging.getLogger("precursor").removeHandler(handler)

    accepted = [line for line in handler.lines if "telemetry_accepted" in line]
    assert accepted
    assert all("/private/route" not in line and "'route'" not in line for line in accepted)


@pytest.mark.parametrize("mode", ["disabled", "memory", "mongodb"])
def test_startup_log_reports_storage_mode_without_uri(mode, capsys):
    uri = "mongodb://user:s3cret@db.internal:27017" if mode == "mongodb" else None
    create_app(Settings(storage_mode=mode, mongodb_uri=uri))
    output = capsys.readouterr().out

    assert f'"storage_mode": "{mode}"' in output
    assert "s3cret" not in output and "db.internal" not in output


def test_dead_worker_is_not_accepting():
    async def scenario():
        service = IngestionService(FakeStorage())
        await service.start()
        assert service.enabled
        service._worker.cancel()
        await asyncio.gather(service._worker, return_exceptions=True)
        assert service.submit(make_event()) is False
        assert service.counters.dropped == 1
        await service.stop()

    asyncio.run(scenario())
