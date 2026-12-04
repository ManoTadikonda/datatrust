"""Enumerations that mirror the SQL schema.

These live outside both ``quality`` and ``incidents`` on purpose. Severity is
configured alongside a quality check but describes an incident, and failure
categories are referenced by ingestion, quality, and incidents alike. Homing
them in any one of those packages creates an import cycle, and resolving that
cycle with a local import inside a function would hide a layering problem
rather than fix it.

Each value here has a counterpart in ``sql/migrations``; a test asserts the
two stay in step.
"""

from __future__ import annotations

from enum import StrEnum


class FailureCategory(StrEnum):
    """Mirrors ``datatrust.failure_category``."""

    DUPLICATE_EVENT = "DUPLICATE_EVENT"
    SCHEMA_DRIFT = "SCHEMA_DRIFT"
    MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"
    LATE_ARRIVING_DATA = "LATE_ARRIVING_DATA"
    CONSUMER_INTERRUPTION = "CONSUMER_INTERRUPTION"
    PROCESSING_FAILURE = "PROCESSING_FAILURE"
    FINANCIAL_RECONCILIATION = "FINANCIAL_RECONCILIATION"
    DOWNSTREAM_CORRUPTION = "DOWNSTREAM_CORRUPTION"
    REFERENTIAL_INTEGRITY = "REFERENTIAL_INTEGRITY"
    FRESHNESS_VIOLATION = "FRESHNESS_VIOLATION"
    VOLUME_ANOMALY = "VOLUME_ANOMALY"
    RANGE_VIOLATION = "RANGE_VIOLATION"
    NULL_VIOLATION = "NULL_VIOLATION"


class Severity(StrEnum):
    """Mirrors ``datatrust.severity``. Drives triage, not whether to act."""

    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class BatchStatus(StrEnum):
    """Mirrors ``datatrust.batch_status``."""

    OPEN = "OPEN"
    COMMITTED = "COMMITTED"
    FAILED = "FAILED"
    REPLAYED = "REPLAYED"


class TrustStatus(StrEnum):
    """Mirrors ``datatrust.trust_status``."""

    TRUSTED = "TRUSTED"
    DEGRADED = "DEGRADED"
    UNTRUSTED = "UNTRUSTED"
    REBUILDING = "REBUILDING"
