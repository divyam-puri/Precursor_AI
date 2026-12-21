from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from app.main import create_app


@pytest.fixture()
def client() -> TestClient:
    """A client backed by a brand-new app, so every test starts with empty metrics."""
    return TestClient(create_app())


@pytest.fixture()
def make_event():
    def _make(**overrides):
        event = {
            "application_id": "lignin-portal",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "route": "/api/lignin/samples/{sample_id}",
            "method": "GET",
            "status_code": 200,
            "duration_ms": 42.5,
            "environment": "production",
        }
        event.update(overrides)
        return event

    return _make
