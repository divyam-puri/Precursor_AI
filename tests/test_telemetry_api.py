import asyncio
import logging
import threading
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

import app.main
from app.config import Settings
from app.database.connection import MongoStorage, WriteOutcome, WriteResult
from app.main import create_app

URL = "/api/v1/telemetry"
SUMMARY_URL = "/api/v1/telemetry/summary"

_NOW = datetime.now(timezone.utc)

INVALID_OVERRIDES = [
    pytest.param({"application_id": ""}, id="empty-application-id"),
    pytest.param({"application_id": "bad id!"}, id="bad-application-id"),
    pytest.param({"route": "no-leading-slash"}, id="route-without-slash"),
    pytest.param({"route": "/login?token=abc"}, id="route-with-query-string"),
    pytest.param({"route": "/page#frag"}, id="route-with-fragment"),
    pytest.param({"route": "/has space"}, id="route-with-whitespace"),
    pytest.param({"route": "/" + "a" * 300}, id="route-too-long"),
    pytest.param({"method": "FETCH"}, id="unknown-method"),
    pytest.param({"status_code": 99}, id="status-too-low"),
    pytest.param({"status_code": 600}, id="status-too-high"),
    pytest.param({"status_code": "abc"}, id="status-not-int"),
    pytest.param({"duration_ms": -1}, id="negative-duration"),
    pytest.param({"duration_ms": 3_600_001}, id="duration-too-large"),
    pytest.param({"environment": "Prod uction"}, id="bad-environment"),
    pytest.param({"timestamp": "2026-12-21T10:00:00"}, id="naive-timestamp"),
    pytest.param({"timestamp": "not-a-date"}, id="garbage-timestamp"),
    pytest.param({"timestamp": (_NOW + timedelta(days=1)).isoformat()}, id="future-timestamp"),
    pytest.param({"authorization": "Bearer abc"}, id="extra-field-authorization"),
    pytest.param({"body": {"password": "x"}}, id="extra-field-body"),
]


def test_summary_is_empty_initially(client):
    body = client.get(SUMMARY_URL).json()
    assert body["total_requests"] == 0
    assert body["requests_by_status_code"] == {}
    assert body["latency"] == {"average_ms": None, "maximum_ms": None}
    assert "resets" in body["persistence"]


def test_accepts_valid_event(client, make_event):
    response = client.post(URL, json=make_event())
    assert response.status_code == 202
    assert response.json() == {"status": "accepted"}
    assert client.get(SUMMARY_URL).json()["total_requests"] == 1


def test_summary_reflects_ingested_events(client, make_event):
    for status, duration in [(200, 10), (200, 30), (404, 20), (503, 100)]:
        assert client.post(URL, json=make_event(status_code=status, duration_ms=duration)).status_code == 202

    body = client.get(SUMMARY_URL).json()
    assert body["total_requests"] == 4
    assert body["requests_by_status_code"] == {"200": 2, "404": 1, "503": 1}
    assert body["latency"] == {"average_ms": 40.0, "maximum_ms": 100.0}
    assert body["errors"] == {
        "client_errors_4xx": 1,
        "server_errors_5xx": 1,
        "total_errors": 2,
        "error_rate": 0.5,
    }
    assert body["last_event_received_at"] is not None


def test_method_and_environment_are_normalised(client, make_event):
    response = client.post(URL, json=make_event(method="get", environment="Production"))
    assert response.status_code == 202


def test_timestamp_with_offset_is_accepted(client, make_event):
    ts = datetime.now(timezone(timedelta(hours=5, minutes=30))).isoformat()
    assert client.post(URL, json=make_event(timestamp=ts)).status_code == 202


@pytest.mark.parametrize("overrides", INVALID_OVERRIDES)
def test_rejects_invalid_events_and_does_not_count_them(client, make_event, overrides):
    response = client.post(URL, json=make_event(**overrides))
    assert response.status_code == 422
    assert client.get(SUMMARY_URL).json()["total_requests"] == 0


@pytest.mark.parametrize(
    "field",
    ["application_id", "timestamp", "route", "method", "status_code", "duration_ms", "environment"],
)
def test_rejects_missing_required_field(client, make_event, field):
    event = make_event()
    del event[field]
    assert client.post(URL, json=event).status_code == 422


def test_rejects_malformed_json(client):
    response = client.post(URL, content="{not json", headers={"Content-Type": "application/json"})
    assert response.status_code == 422
    assert client.get(SUMMARY_URL).json()["total_requests"] == 0


def test_rejects_non_finite_duration(client, make_event):
    raw = (
        '{"application_id":"a","timestamp":"%s","route":"/x","method":"GET",'
        '"status_code":200,"duration_ms":Infinity,"environment":"test"}' % _NOW.isoformat()
    )
    response = client.post(URL, content=raw, headers={"Content-Type": "application/json"})
    assert response.status_code == 422


class _ListHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines: list[str] = []

    def emit(self, record):
        self.lines.append(f"{record.getMessage()} {getattr(record, 'fields', {})}")


def test_rejected_values_are_not_echoed_or_logged(make_event):
    app = create_app()
    handler = _ListHandler()
    logging.getLogger("precursor").addHandler(handler)
    try:
        client = TestClient(app)
        secret = "SECRET-TOKEN-123"
        response = client.post(
            URL,
            json=make_event(route=f"/login?token={secret}", authorization=f"Bearer {secret}"),
        )
    finally:
        logging.getLogger("precursor").removeHandler(handler)

    assert response.status_code == 422
    assert secret not in response.text
    assert handler.lines, "a rejection should be logged"
    assert all(secret not in line for line in handler.lines)


def test_accepted_event_is_logged_with_metadata_only(make_event):
    app = create_app()
    handler = _ListHandler()
    logging.getLogger("precursor").addHandler(handler)
    try:
        TestClient(app).post(URL, json=make_event())
    finally:
        logging.getLogger("precursor").removeHandler(handler)

    assert any("telemetry_accepted" in line and "lignin-portal" in line for line in handler.lines)


def test_unexpected_errors_return_generic_500(make_event):
    class ExplodingCollector:
        def record(self, event):
            raise RuntimeError("boom-internal-detail")

        def summary(self):
            raise RuntimeError("boom-internal-detail")

    app = create_app()
    app.state.collector = ExplodingCollector()
    client = TestClient(app, raise_server_exceptions=False)

    for response in (client.post(URL, json=make_event()), client.get(SUMMARY_URL)):
        assert response.status_code == 500
        assert response.json() == {"detail": "Internal server error"}
        assert "boom-internal-detail" not in response.text


# --- ingestion integration ---------------------------------------------------- #
PERSISTED_FIELDS = {
    "application_id", "environment", "timestamp", "method",
    "status_code", "duration_ms", "receive_time",
}
ACCEPTED = {"status": "accepted"}
UNAVAILABLE = {"detail": "Telemetry ingestion unavailable"}
MONGO_URI = "mongodb://127.0.0.1:27017"


class HeldStorage:
    """Every write stays open until the test releases it."""

    def __init__(self):
        self.entered = threading.Event()
        self.release = asyncio.Event()
        self.completed = 0

    async def start(self):
        pass

    async def wait_ready(self):
        return True

    async def write(self, record):
        self.entered.set()
        await self.release.wait()
        self.completed += 1
        return WriteResult(WriteOutcome.STORED)

    async def close(self):
        pass


class FakeMongoClient:
    def __init__(self):
        self.documents = []

    def __call__(self, uri, **options):
        return self

    def __getitem__(self, name):
        return self

    async def create_index(self, key, **kwargs):
        pass

    async def insert_one(self, document):
        self.documents.append(document)
        return type("Result", (), {"acknowledged": True})()

    async def close(self):
        pass


def total(client):
    return client.get(SUMMARY_URL).json()["total_requests"]


@pytest.mark.parametrize("lifespan", [False, True])
def test_disabled_storage_accepts_with_and_without_lifespan(make_event, lifespan):
    client = TestClient(create_app(Settings()))
    if lifespan:
        client.__enter__()
    try:
        response = client.post(URL, json=make_event())
        assert (response.status_code, response.json()) == (202, ACCEPTED)
        assert total(client) == 1
    finally:
        if lifespan:
            client.__exit__(None, None, None)


def test_memory_mode_queues_and_stores_the_event(make_event):
    application = create_app(Settings(storage_mode="memory"))
    with TestClient(application) as client:
        response = client.post(URL, json=make_event())
        assert (response.status_code, response.json()) == (202, ACCEPTED)
        assert total(client) == 1
    assert application.state.ingestion.counters.stored == 1


def test_mongodb_mode_stores_only_allowed_fields(make_event, monkeypatch):
    fake = FakeMongoClient()
    monkeypatch.setattr(
        app.main,
        "create_storage",
        lambda settings: MongoStorage(
            MONGO_URI, "db", timeout_ms=100, retention_days=30, client_factory=fake
        ),
    )
    settings = Settings(storage_mode="mongodb", mongodb_uri=MONGO_URI)
    with TestClient(create_app(settings)) as client:
        response = client.post(URL, json=make_event())
        assert (response.status_code, response.json()) == (202, ACCEPTED)
    assert [set(document) for document in fake.documents] == [PERSISTED_FIELDS]


def test_post_does_not_wait_and_full_queue_returns_503(make_event, monkeypatch):
    storage = HeldStorage()
    monkeypatch.setattr(app.main, "create_storage", lambda settings: storage)
    application = create_app(Settings(storage_mode="memory", queue_capacity=1))
    with TestClient(application) as client:
        try:
            assert client.post(URL, json=make_event()).status_code == 202
            assert storage.entered.wait(1)
            assert storage.completed == 0  # 202 arrived with the write still open
            assert client.post(URL, json=make_event()).status_code == 202  # queued

            response = client.post(URL, json=make_event(status_code=500))
            assert (response.status_code, response.json()) == (503, UNAVAILABLE)
            summary = client.get(SUMMARY_URL).json()
            assert summary["total_requests"] == 2
            assert summary["requests_by_status_code"] == {"200": 2}
        finally:
            client.portal.call(storage.release.set)
    assert application.state.ingestion.counters.dropped == 1


def test_stopped_ingestion_returns_503_without_counting_or_logging(make_event):
    application = create_app(Settings(storage_mode="memory"))
    handler = _ListHandler()
    with TestClient(application) as client:
        client.portal.call(application.state.ingestion.stop)
        logging.getLogger("precursor").addHandler(handler)
        try:
            response = client.post(URL, json=make_event())
        finally:
            logging.getLogger("precursor").removeHandler(handler)
        assert (response.status_code, response.json()) == (503, UNAVAILABLE)
        assert total(client) == 0
    assert not any("telemetry_accepted" in line for line in handler.lines)


@pytest.mark.parametrize("mode", ["memory", "mongodb"])
def test_enabled_storage_without_lifespan_returns_503(make_event, mode):
    uri = MONGO_URI if mode == "mongodb" else None
    client = TestClient(create_app(Settings(storage_mode=mode, mongodb_uri=uri)))
    response = client.post(URL, json=make_event())
    assert (response.status_code, response.json()) == (503, UNAVAILABLE)
    assert total(client) == 0


def test_openapi_documents_503():
    responses = create_app(Settings()).openapi()["paths"][URL]["post"]["responses"]
    assert {"202", "422", "503"} <= set(responses)
    assert responses["503"]["content"]["application/json"]["example"] == UNAVAILABLE
    assert "not accepted" in responses["503"]["description"]
