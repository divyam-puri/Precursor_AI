"""PRECURSOR AI application entrypoint (telemetry ingestion, v0.1)."""
from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from app.collector.metrics import MetricsCollector
from app.collector.windowed import WindowedMetricsCollector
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
from app.services.scheduler import AssessmentScheduler

logger = logging.getLogger(f"{LOGGER_NAME}.telemetry")

router = APIRouter(prefix="/api/v1/telemetry", tags=["telemetry"])


UNAVAILABLE_DETAIL = "Telemetry ingestion unavailable"

UNAVAILABLE_RESPONSE = {
    "description": (
        "Storage is enabled but the event could not be queued (queue full, or ingestion "
        "not running or not accepting events). The event was not accepted or counted."
    ),
    "content": {
        "application/json": {
            "schema": {
                "type": "object",
                "properties": {"detail": {"type": "string"}},
                "required": ["detail"],
            },
            "example": {"detail": UNAVAILABLE_DETAIL},
        }
    },
}


def get_collector(request: Request) -> MetricsCollector:
    return request.app.state.collector


def _accept_event(app: FastAPI, event: TelemetryEvent) -> bool:
    """Queue the event if storage is enabled. False means it must be rejected."""
    ingestion: IngestionService | None = app.state.ingestion
    if ingestion is None:  # the lifespan has not run
        return app.state.storage_mode == "disabled"
    return not ingestion.enabled or ingestion.submit(event)


def _record_window(app: FastAPI, event: TelemetryEvent) -> None:
    """Feed windowed analytics. Never raises into the request."""
    try:
        windowed: WindowedMetricsCollector = app.state.windowed
        if not windowed.record(event):
            dropped = windowed.dropped_events
            if dropped == 1 or dropped % 1000 == 0:  # avoid one log line per event
                log_event(logger, logging.WARNING, "window_capacity_reached", dropped_events=dropped)
    except Exception as exc:
        # Type only: an exception message could contain event data.
        log_event(logger, logging.ERROR, "window_record_failed", error_type=type(exc).__name__)
        _mark_window_loss(app, event)


def _mark_window_loss(app: FastAPI, event: TelemetryEvent) -> None:
    try:
        app.state.windowed.mark_loss(event.application_id, event.environment)
    except Exception as exc:
        log_event(logger, logging.ERROR, "window_mark_loss_failed", error_type=type(exc).__name__)


def _log_window_drops(app: FastAPI) -> None:
    """Log the exact final drop count, which the throttled warnings can lag behind."""
    try:
        dropped = app.state.windowed.dropped_events
        if dropped:
            log_event(logger, logging.WARNING, "window_dropped_total", dropped_events=dropped)
    except Exception as exc:
        log_event(logger, logging.ERROR, "window_drop_report_failed", error_type=type(exc).__name__)


@router.post(
    "",
    response_model=TelemetryAccepted,
    status_code=202,
    responses={503: UNAVAILABLE_RESPONSE},
)
async def ingest_telemetry(
    event: TelemetryEvent,
    request: Request,
    collector: MetricsCollector = Depends(get_collector),
) -> TelemetryAccepted:
    """Accept one telemetry event.

    202 means the event was queued for storage, or only counted in memory when
    storage is disabled. It does not mean the event has been durably stored.
    """
    if not _accept_event(request.app, event):
        _mark_window_loss(request.app, event)
        raise HTTPException(status_code=503, detail=UNAVAILABLE_DETAIL)
    collector.record(event)
    _record_window(request.app, event)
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


def _start_scheduler(app: FastAPI, interval_seconds: int) -> AssessmentScheduler | None:
    """Start periodic assessment. A failure is logged and never stops ingestion."""
    app_logger = logging.getLogger(f"{LOGGER_NAME}.app")
    try:
        scheduler = AssessmentScheduler(
            app.state.windowed, app.state.detector_policy, interval_seconds
        )
        scheduler.start()
    except Exception as exc:
        log_event(
            app_logger,
            logging.ERROR,
            "assessment_scheduler_start_failed",
            error_type=type(exc).__name__,
        )
        return None
    log_event(
        app_logger,
        logging.INFO,
        "assessment_scheduler_started",
        interval_seconds=interval_seconds,
        scope="this process only; run a single worker",
    )
    return scheduler


async def _stop_scheduler(scheduler: AssessmentScheduler) -> None:
    """Cancel and await the scheduler. A failure is logged so shutdown continues."""
    app_logger = logging.getLogger(f"{LOGGER_NAME}.app")
    try:
        if not scheduler.running:  # the loop ended by itself; stop() discards why
            log_event(app_logger, logging.ERROR, "assessment_scheduler_not_running")
        await scheduler.stop()
    except Exception as exc:
        log_event(
            app_logger,
            logging.ERROR,
            "assessment_scheduler_stop_failed",
            error_type=type(exc).__name__,
        )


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
        ingestion = IngestionService(
            create_storage(settings),
            queue_capacity=settings.queue_capacity,
            drain_timeout_seconds=settings.drain_timeout_seconds,
        )
        await ingestion.start()
        app.state.ingestion = ingestion
        scheduler: AssessmentScheduler | None = None
        try:
            if settings.assessment_interval_seconds:
                scheduler = _start_scheduler(app, settings.assessment_interval_seconds)
                app.state.assessment_scheduler = scheduler
            yield
        finally:
            try:
                if scheduler is not None:
                    await _stop_scheduler(scheduler)
            finally:  # runs even if shutdown is cancelled while the scheduler stops
                await ingestion.stop()
                _log_window_drops(app)

    app = FastAPI(
        lifespan=lifespan,
        title="PRECURSOR AI",
        version=APP_VERSION,
        description="Predictive cloud reliability platform - telemetry ingestion.",
    )
    app.state.collector = MetricsCollector()
    app.state.windowed = WindowedMetricsCollector(
        bucket_seconds=settings.window_bucket_seconds,
        bucket_count=settings.window_bucket_count,
        max_pairs=settings.max_aggregation_pairs,
    )
    app.state.detector_policy = settings.detector  # for app.services.assessment
    app.state.storage_mode = settings.storage_mode
    app.state.ingestion = None  # created by the lifespan
    app.state.assessment_scheduler = None  # created by the lifespan when enabled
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
