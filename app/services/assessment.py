"""On-demand assessment of one (application_id, environment) pair.

Connects the windowed collector to the detector; no framework code. The policy
and collector are passed in. No counts are recorded or changed: taking the
snapshot only applies the collector's normal time-based expiry.
"""
from __future__ import annotations

from app.collector.windowed import WindowedMetricsCollector
from app.risk_engine.detector import DetectorPolicy, PairAssessment, assess


def assess_pair(
    collector: WindowedMetricsCollector,
    policy: DetectorPolicy,
    application_id: str,
    environment: str,
) -> PairAssessment:
    """Assess what the collector currently holds for one pair.

    Identifiers are normalised as ``TelemetryEvent`` normalises them, and the
    result carries the normalised values. An unknown, expired or invalid pair
    gives ``telemetry_unavailable`` / ``not_tracked``.
    """
    application_id = application_id.strip()
    environment = environment.strip().lower()
    snapshot = collector.snapshot(application_id, environment)
    return assess(application_id, environment, snapshot, policy)
