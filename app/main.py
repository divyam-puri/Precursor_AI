"""PRECURSOR AI application entrypoint (telemetry ingestion, v0.1)."""
from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import APIRouter, Depends, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from app.collector.metrics import MetricsCollector
from app.config import (
    APP_NAME,
    APP_VERSION,
    LOGGER_NAME,
    Settings,
    configure_logging,
    get_settings,
    log_event,
)
from app.database.connection import create_storage
from app.schemas.telemetry import TelemetryAccepted, TelemetryEvent, TelemetrySummary
from app.services.ingestion import IngestionService

logger = logging.getLogger(f"{LOGGER_NAME}.telemetry")

router = APIRouter(prefix="/api/v1/telemetry", tags=["telemetry"])


def get_collector(request: Request) -> MetricsCollector:
    return request.app.state.collector


@router.post("", response_model=TelemetryAccepted, status_code=202)
async def ingest_telemetry(
    event: TelemetryEvent,
    collector: MetricsCollector = Depends(get_collector),
) -> TelemetryAccepted:
    collector.record(event)
    log_event(
        logger,
        logging.INFO,
        "telemetry_accepted",
        application_id=event.application_id,
        environment=event.environment,
        method=event.method,
        status_code=event.status_code,
        duration_ms=event.duration_ms,
    )
    return TelemetryAccepted()


@router.get("/summary", response_model=TelemetrySummary)
async def telemetry_summary(
    collector: MetricsCollector = Depends(get_collector),
) -> TelemetrySummary:
    return collector.summary()


def _register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        # FastAPI's default 422 body echoes the submitted values ("input"), which could
        # leak secrets a client sent by mistake. Return only location, message and type.
        errors = [
            {"loc": list(err["loc"]), "msg": err["msg"], "type": err["type"]}
            for err in exc.errors()
        ]
        # Log only counts: never submitted values or field names chosen by the client.
        log_event(
            logger,
            logging.WARNING,
            "telemetry_rejected",
            path=request.url.path,  # path only, never the query string
            method=request.method,
            error_count=len(errors),
        )
        return JSONResponse(status_code=422, content={"detail": errors})

    @app.exception_handler(Exception)
    async def handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
        log_event(
            logger,
            logging.ERROR,
            "unhandled_error",
            exc_info=exc,
            path=request.url.path,
            method=request.method,
            error_type=type(exc).__name__,
        )
        return JSONResponse(status_code=500, content={"detail": "Internal server error"})


def create_app(settings: Settings | None = None) -> FastAPI:
    """Application factory (also used by tests to get a fresh, empty collector)."""
    settings = settings or get_settings()
    configure_logging(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        # Stage 2: the pipeline runs, but no route submits to it yet (Stage 3).
        ingestion = IngestionService(
            create_storage(settings),
            queue_capacity=settings.queue_capacity,
            drain_timeout_seconds=settings.drain_timeout_seconds,
        )
        await ingestion.start()
        app.state.ingestion = ingestion
        try:
            yield
        finally:
            await ingestion.stop()

    app = FastAPI(
        lifespan=lifespan,
        title="PRECURSOR AI",
        version=APP_VERSION,
        description="Predictive cloud reliability platform - telemetry ingestion.",
    )
    app.state.collector = MetricsCollector()
    app.include_router(router)
    _register_exception_handlers(app)

    log_event(
        logging.getLogger(f"{LOGGER_NAME}.app"),
        logging.INFO,
        "app_started",
        service=APP_NAME,
        version=APP_VERSION,
        storage_mode=settings.storage_mode,  # the mode name only, never the URI
        metrics="in-memory (resets on restart)",
    )
    return app


app = create_app()
