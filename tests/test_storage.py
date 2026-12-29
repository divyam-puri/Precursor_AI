import asyncio
import logging
from dataclasses import fields
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from bson.errors import InvalidDocument
from pymongo import errors

from app.config import ConfigurationError, Settings
from app.database.connection import (
    TTL_INDEX_NAME,
    MemoryStorage,
    MongoStorage,
    TelemetryRecord,
    WriteOutcome,
    classify_write_error,
    create_storage,
)
from app.schemas.telemetry import TelemetryEvent

SECRET_URI = "mongodb://user:s3cret@127.0.0.1:27017"
PERSISTED_FIELDS = {
    "application_id", "environment", "timestamp", "method",
    "status_code", "duration_ms", "receive_time",
}


def make_record(application_id="app-a", route="/private/route/{id}"):
    return TelemetryRecord.from_event(
        TelemetryEvent(
            application_id=application_id,
            timestamp=datetime.now(timezone.utc),
            route=route,
            method="GET",
            status_code=200,
            duration_ms=1.0,
            environment="test",
        )
    )


class FakeClient:
    """Stands in for AsyncMongoClient and its one collection."""

    def __init__(self, index_failures=0):
        self.index_failures = index_failures
        self.index_calls: list[tuple] = []
        self.documents: list[dict] = []
        self.options: dict = {}
        self.closed = False
        self.write_error: Exception | None = None
        self.acknowledged = True

    def __call__(self, uri, **options):
        self.options = options
        return self

    def __getitem__(self, name):
        return self  # acts as both database and collection

    async def create_index(self, key, **kwargs):
        self.index_calls.append((asyncio.get_running_loop().time(), key, kwargs))
        if len(self.index_calls) <= self.index_failures:
            raise errors.OperationFailure(f"denied for {SECRET_URI}")

    async def insert_one(self, document):
        if self.write_error:
            raise self.write_error
        self.documents.append(document)
        return SimpleNamespace(acknowledged=self.acknowledged)

    async def close(self):
        self.closed = True


def make_mongo(client, retry=0.05, retention_days=30):
    return MongoStorage(
        SECRET_URI, "db", timeout_ms=100, retention_days=retention_days,
        index_retry_seconds=retry, client_factory=client,
    )


def test_record_has_only_allowed_fields():
    record = make_record()
    assert {f.name for f in fields(record)} == PERSISTED_FIELDS
    assert set(record.to_document()) == PERSISTED_FIELDS
    assert "/private/route" not in repr(record.to_document())


def test_memory_storage_enforces_limit():
    async def scenario():
        storage = MemoryStorage(max_records=3)
        for i in range(10):
            await storage.write(make_record(f"app-{i}"))
        assert [r.application_id for r in storage.records] == ["app-7", "app-8", "app-9"]

    asyncio.run(scenario())


def test_create_storage_modes():
    assert create_storage(Settings()) is None
    assert isinstance(create_storage(Settings(storage_mode="memory")), MemoryStorage)
    mongo = create_storage(Settings(storage_mode="mongodb", mongodb_uri=SECRET_URI))
    assert isinstance(mongo, MongoStorage)


def test_client_disables_retries_and_requires_acknowledgement():
    client = FakeClient()
    make_mongo(client)
    assert client.options["retryWrites"] is False
    assert client.options["w"] == "majority"
    assert client.options["timeoutMS"] == 100


def test_index_is_created_with_configured_retention_before_writes():
    async def scenario():
        client = FakeClient()
        storage = make_mongo(client, retention_days=7)
        assert await storage.wait_ready() is False  # not started
        assert (await storage.write(make_record())).outcome is WriteOutcome.FAILED
        await storage.start()
        assert await storage.wait_ready() is True
        assert (await storage.write(make_record())).outcome is WriteOutcome.STORED
        _, key, kwargs = client.index_calls[0]
        assert key == "receive_time"
        assert kwargs == {"name": TTL_INDEX_NAME, "expireAfterSeconds": 7 * 86_400}
        assert set(client.documents[0]) == PERSISTED_FIELDS
        await storage.close()
        assert client.closed

    asyncio.run(scenario())


def test_index_failure_blocks_writes_then_recovers(caplog):
    async def scenario():
        client = FakeClient(index_failures=2)
        storage = make_mongo(client, retry=0.05)
        await storage.start()
        assert await storage.wait_ready() is False
        assert (await storage.write(make_record())).outcome is WriteOutcome.FAILED
        assert client.documents == []
        for _ in range(100):
            if await storage.wait_ready():
                break
            await asyncio.sleep(0.01)
        assert (await storage.write(make_record())).outcome is WriteOutcome.STORED
        times = [call[0] for call in client.index_calls]
        assert len(times) == 3
        assert all(later - earlier >= 0.045 for earlier, later in zip(times, times[1:]))
        await storage.close()

    logger = logging.getLogger("precursor")
    logger.addHandler(caplog.handler)
    try:
        asyncio.run(scenario())
    finally:
        logger.removeHandler(caplog.handler)
    logged = " ".join(f"{r.getMessage()} {getattr(r, 'fields', {})}" for r in caplog.records)
    assert "OperationFailure" in logged
    assert "s3cret" not in logged and "denied" not in logged


def test_default_index_retry_interval_is_five_seconds():
    client = FakeClient()
    storage = MongoStorage(
        SECRET_URI, "db", timeout_ms=100, retention_days=30, client_factory=client
    )
    assert storage._index_retry_seconds == 5.0


def test_close_cancels_pending_index_retry():
    async def scenario():
        storage = make_mongo(FakeClient(index_failures=99), retry=60)
        await storage.start()
        await storage.wait_ready()
        await asyncio.wait_for(storage.close(), 1)
        assert asyncio.all_tasks() == {asyncio.current_task()}

    asyncio.run(scenario())


def test_hanging_client_close_is_bounded_and_logged(caplog):
    class HangingClose(FakeClient):
        async def close(self):
            await asyncio.Event().wait()

    async def scenario():
        storage = MongoStorage(
            SECRET_URI, "db", timeout_ms=100, retention_days=30,
            close_timeout_seconds=0.05, client_factory=HangingClose(),
        )
        await asyncio.wait_for(storage.close(), 1)

    logger = logging.getLogger("precursor")
    logger.addHandler(caplog.handler)
    try:
        asyncio.run(scenario())
    finally:
        logger.removeHandler(caplog.handler)
    assert any(r.getMessage() == "storage_close_failed" for r in caplog.records)


def test_unreachable_server_is_not_ready():
    async def scenario():
        storage = MongoStorage(
            "mongodb://127.0.0.1:1", "db", timeout_ms=200, retention_days=30
        )
        await storage.start()
        assert await asyncio.wait_for(storage.wait_ready(), 5) is False
        await storage.close()

    asyncio.run(scenario())


def test_invalid_uri_error_is_sanitised():
    with pytest.raises(ConfigurationError) as info:
        MongoStorage("http://user:s3cret@host", "db", timeout_ms=100, retention_days=30)
    assert "s3cret" not in str(info.value)
    assert info.value.__suppress_context__


@pytest.mark.parametrize(
    "error,outcome",
    [
        (errors.ServerSelectionTimeoutError("x"), WriteOutcome.FAILED),
        (errors.OperationFailure("x"), WriteOutcome.FAILED),
        (errors.DuplicateKeyError("x"), WriteOutcome.FAILED),
        (InvalidDocument("x"), WriteOutcome.FAILED),
        (errors.NetworkTimeout("x"), WriteOutcome.UNCERTAIN),
        (errors.AutoReconnect("x"), WriteOutcome.UNCERTAIN),
        (errors.WriteConcernError("x"), WriteOutcome.UNCERTAIN),
        (errors.ExecutionTimeout("x"), WriteOutcome.UNCERTAIN),
        (RuntimeError("x"), WriteOutcome.UNCERTAIN),
    ],
)
def test_write_error_classification(error, outcome):
    assert classify_write_error(error) is outcome


def test_unacknowledged_write_is_not_reported_as_stored():
    async def scenario():
        client = FakeClient()
        client.acknowledged = False
        storage = make_mongo(client)
        await storage.start()
        await storage.wait_ready()
        assert (await storage.write(make_record())).outcome is WriteOutcome.UNCERTAIN
        await storage.close()

    asyncio.run(scenario())


# --- lifecycle --------------------------------------------------------------- #
@pytest.fixture()
def storage_log(caplog):
    logger = logging.getLogger("precursor")
    logger.addHandler(caplog.handler)
    yield lambda: [(r.getMessage(), getattr(r, "fields", {})) for r in caplog.records]
    logger.removeHandler(caplog.handler)


class BlockingIndex(FakeClient):
    async def create_index(self, key, **kwargs):
        await asyncio.Event().wait()


def test_cancelling_index_task_propagates_and_is_not_logged(storage_log):
    async def scenario():
        storage = make_mongo(BlockingIndex())
        await storage.start()
        await asyncio.sleep(0)
        task = storage._index_task
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await asyncio.wait_for(storage.wait_ready(), 1) is False

    asyncio.run(scenario())
    assert storage_log() == []


def test_wait_ready_returns_if_task_is_cancelled_before_it_runs():
    async def scenario():
        storage = make_mongo(FakeClient())
        await storage.start()
        waiter = asyncio.create_task(storage.wait_ready())
        storage._index_task.cancel()
        assert await asyncio.wait_for(waiter, 1) is False
        assert await asyncio.wait_for(storage.wait_ready(), 1) is False

    asyncio.run(scenario())


def test_unexpected_index_task_death_is_reported_without_message(storage_log):
    class Fatal(BaseException):
        pass

    class Dies(FakeClient):
        async def create_index(self, key, **kwargs):
            raise Fatal(SECRET_URI)

    async def scenario():
        storage = make_mongo(Dies())
        await storage.start()
        assert await asyncio.wait_for(storage.wait_ready(), 1) is False
        assert (await storage.write(make_record())).outcome is WriteOutcome.FAILED
        await storage.close()

    asyncio.run(scenario())
    assert ("ttl_index_task_failed", {"error_type": "Fatal"}) in storage_log()
    assert "s3cret" not in repr(storage_log())


def test_close_stops_loop_when_driver_turns_cancellation_into_an_error(storage_log):
    class Converts(FakeClient):
        async def create_index(self, key, **kwargs):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                raise errors.AutoReconnect("interrupted") from None

    async def scenario():
        storage = make_mongo(Converts(), retry=60)
        await storage.start()
        await asyncio.sleep(0)
        await asyncio.wait_for(storage.close(), 1)
        assert storage._index_task.done()

    asyncio.run(scenario())
    assert storage_log() == []


@pytest.mark.parametrize("stuck", ["create_index", "close"])
def test_close_returns_when_cancellation_is_ignored(stuck, storage_log):
    async def scenario():
        release = asyncio.Event()

        async def ignore_cancel(*args, **kwargs):
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    pass

        client = FakeClient()
        setattr(client, stuck, ignore_cancel)
        storage = MongoStorage(
            SECRET_URI, "db", timeout_ms=100, retention_days=30,
            close_timeout_seconds=0.05, client_factory=client,
        )
        await storage.start()
        await asyncio.sleep(0.01)
        closing = asyncio.create_task(storage.close())
        done, _ = await asyncio.wait({closing}, timeout=1)
        release.set()  # let the stuck task finish so the loop can exit
        assert done

    asyncio.run(scenario())
    assert ("storage_close_failed", {"error_type": "TimeoutError"}) in storage_log()


def test_cancelled_close_still_attempts_client_close():
    class SlowToCancel(FakeClient):
        async def create_index(self, key, **kwargs):
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0.05)

    async def scenario():
        client = SlowToCancel()
        storage = make_mongo(client)
        await storage.start()
        await asyncio.sleep(0)
        closing = asyncio.create_task(storage.close())
        await asyncio.sleep(0.01)  # close() is now waiting for the index task
        closing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await closing
        assert client.closed

    asyncio.run(scenario())


def test_cancelling_client_close_propagates_and_cancels_it():
    class HangingClose(FakeClient):
        async def close(self):
            await asyncio.Event().wait()

    async def scenario():
        storage = make_mongo(HangingClose())
        closing = asyncio.create_task(storage.close())
        await asyncio.sleep(0.01)
        closing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await closing
        await asyncio.sleep(0)
        assert storage._client_close_task.cancelled()

    asyncio.run(scenario())


def test_write_after_close_fails_without_calling_insert():
    async def scenario():
        client = FakeClient()
        storage = make_mongo(client)
        await storage.start()
        assert await storage.wait_ready() is True
        await storage.close()
        result = await storage.write(make_record())
        assert result.outcome is WriteOutcome.FAILED
        assert result.error_type == "StorageNotReady"
        assert client.documents == []

    asyncio.run(scenario())


class CountingClose(FakeClient):
    """Counts close() calls and holds each one until released."""

    def __init__(self):
        super().__init__()
        self.close_calls = 0
        self.release = asyncio.Event()

    async def close(self):
        self.close_calls += 1
        await self.release.wait()


def test_concurrent_close_calls_share_one_client_close():
    async def scenario():
        client = CountingClose()
        storage = make_mongo(client)
        first = asyncio.create_task(storage.close())
        second = asyncio.create_task(storage.close())
        await asyncio.sleep(0.01)  # both are now waiting on the client
        assert client.close_calls == 1
        assert not first.done() and not second.done()
        client.release.set()
        await asyncio.wait_for(asyncio.gather(first, second), 1)
        assert client.close_calls == 1

    asyncio.run(scenario())


def test_repeated_close_does_not_close_client_again():
    async def scenario():
        client = CountingClose()
        client.release.set()
        storage = make_mongo(client)
        await storage.close()
        await storage.close()
        assert client.close_calls == 1

    asyncio.run(scenario())
