"""Opt-in tests against a real local MongoDB.

Set PRECURSOR_TEST_MONGODB_URI (localhost only) to run them. Each test creates
its own randomly named database and drops only that database.
"""
import asyncio
import os
import re
import secrets
from datetime import datetime, timezone
from functools import partial

import pytest
from pymongo import AsyncMongoClient
from pymongo.uri_parser import parse_uri

from app.database.connection import TTL_INDEX_NAME, MongoStorage
from app.schemas.telemetry import TelemetryEvent
from app.services.ingestion import IngestionCounters, IngestionService

URI = os.getenv("PRECURSOR_TEST_MONGODB_URI", "").strip()
LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1"}
TEST_DB_RE = re.compile(r"^precursor_test_[0-9a-f]{16}$")

needs_mongodb = pytest.mark.skipif(not URI, reason="PRECURSOR_TEST_MONGODB_URI not set")


def validate_local_uri(uri: str) -> None:
    """Refuse anything but a plain mongodb:// URI whose hosts are all local."""
    if not uri.startswith("mongodb://"):
        raise ValueError("test URI must use mongodb://")
    hosts = [host for host, _ in parse_uri(uri)["nodelist"]]
    if not hosts or any(host.lower() not in LOCAL_HOSTS for host in hosts):
        raise ValueError("test URI must point to localhost only")


@pytest.mark.parametrize("uri", ["mongodb://127.0.0.1:27017", "mongodb://localhost/"])
def test_local_uris_are_allowed(uri):
    validate_local_uri(uri)


@pytest.mark.parametrize(
    "uri",
    [
        "mongodb://db.example.com:27017",
        "mongodb://127.0.0.1:27017,db.example.com:27017",
        "mongodb+srv://cluster.example.com",
    ],
)
def test_remote_uris_are_refused(uri):
    with pytest.raises(ValueError):
        validate_local_uri(uri)


# directConnection stops replica-set discovery from leading to a remote host.
local_client = partial(AsyncMongoClient, directConnection=True)


def with_temp_database(scenario):
    validate_local_uri(URI)

    async def main():
        client = local_client(URI, serverSelectionTimeoutMS=2000, tz_aware=True)
        try:
            name = f"precursor_test_{secrets.token_hex(8)}"
            before = set(await client.list_database_names())
            assert name not in before
            try:
                await scenario(client[name])
            finally:
                assert TEST_DB_RE.match(name)
                await client.drop_database(name)
            after = set(await client.list_database_names())
            assert name not in after
            assert before <= after
        finally:
            await client.close()

    asyncio.run(main())


def make_storage(database, retention_days=30, retry=5.0):
    return MongoStorage(
        URI, database.name, timeout_ms=2000, retention_days=retention_days,
        index_retry_seconds=retry, client_factory=local_client,
    )


def make_event():
    return TelemetryEvent(
        application_id="test-app",
        timestamp=datetime.now(timezone.utc),
        route="/private/route/42",
        method="GET",
        status_code=200,
        duration_ms=1.0,
        environment="test",
    )


@needs_mongodb
def test_events_are_stored_with_ttl_and_without_route():
    async def scenario(database):
        service = IngestionService(make_storage(database, retention_days=7))
        await service.start()
        for _ in range(3):
            assert service.submit(make_event())
        await service.stop()
        assert service.counters == IngestionCounters(stored=3)

        documents = await database.telemetry_events.find().to_list()
        assert len(documents) == 3
        assert set(documents[0]) == {
            "_id", "application_id", "environment", "timestamp", "method",
            "status_code", "duration_ms", "receive_time",
        }
        assert "/private/route" not in repr(documents)
        indexes = await database.telemetry_events.index_information()
        assert indexes[TTL_INDEX_NAME]["expireAfterSeconds"] == 7 * 86_400

    with_temp_database(scenario)


@needs_mongodb
def test_conflicting_index_blocks_writes_until_resolved():
    async def scenario(database):
        await database.telemetry_events.create_index(
            "receive_time", name=TTL_INDEX_NAME, expireAfterSeconds=60
        )
        storage = make_storage(database, retention_days=30, retry=0.1)
        await storage.start()
        try:
            assert await storage.wait_ready() is False
            assert await database.telemetry_events.count_documents({}) == 0
            await database.telemetry_events.drop_index(TTL_INDEX_NAME)
            for _ in range(100):
                if await storage.wait_ready():
                    break
                await asyncio.sleep(0.05)
            assert await storage.wait_ready() is True
        finally:
            await storage.close()

    with_temp_database(scenario)
