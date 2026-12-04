"""The shape every quality check has.

Two rules hold for all of them:

* A failing check must produce **structured evidence**. The database enforces
  this with a CHECK constraint, and so does :class:`CheckResult`, because a
  failure an operator cannot act on is barely better than no detection.
* A check reports what it found. It does not decide what to do about it.
  Severity, recovery eligibility, and incident creation are policy, and live
  in configuration and the incident manager rather than inside the check.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Protocol, runtime_checkable

from datatrust.enums import FailureCategory


@dataclass(frozen=True, slots=True)
class Evidence:
    """One concrete, queryable reason a check failed.

    Deliberately the same shape as the contract-validation evidence written by
    the ingestion path, so an operator reads one format everywhere.
    """

    field_path: str
    message: str
    error_type: str
    observed: Any = None
    entity_id: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "field_path": self.field_path,
            "message": self.message,
            "error_type": self.error_type,
            "observed": _jsonable(self.observed),
            "entity_id": self.entity_id,
        }


@dataclass(frozen=True, slots=True)
class CheckContext:
    """What a check is given to work with.

    ``rows`` are plain dicts rather than ORM objects so a check can run over
    freshly ingested events, a Parquet partition, or a SQL result set without
    caring which.
    """

    dataset: str
    rows: list[dict[str, Any]]
    partition_key: str | None = None
    config: dict[str, Any] = field(default_factory=dict)
    reference: dict[str, Any] = field(default_factory=dict)
    """Supporting data a check needs: known order ids, trailing volume, etc."""

    def setting(self, name: str, default: Any = None) -> Any:
        return self.config.get(name, default)

    def decimal_setting(self, name: str, default: str) -> Decimal:
        """Read a threshold as Decimal.

        Money thresholds parsed as float would reintroduce exactly the
        rounding error the checks exist to catch.
        """
        return Decimal(str(self.config.get(name, default)))


@dataclass(frozen=True, slots=True)
class CheckResult:
    """What a check found."""

    check_id: str
    dataset: str
    passed: bool
    failure_category: FailureCategory
    evidence: list[Evidence] = field(default_factory=list)
    rows_scanned: int = 0
    rows_failed: int = 0
    observed_value: Decimal | None = None
    expected_value: Decimal | None = None
    partition_key: str | None = None
    duration_ms: int | None = None

    def __post_init__(self) -> None:
        if not self.passed and not self.evidence:
            msg = f"check {self.check_id} failed without evidence"
            raise ValueError(msg)
        if self.rows_failed > self.rows_scanned:
            msg = (
                f"check {self.check_id}: rows_failed ({self.rows_failed}) "
                f"exceeds rows_scanned ({self.rows_scanned})"
            )
            raise ValueError(msg)
        if self.passed and self.rows_failed:
            msg = f"check {self.check_id} passed but reported {self.rows_failed} failed rows"
            raise ValueError(msg)

    @property
    def evidence_dicts(self) -> list[dict[str, Any]]:
        return [item.as_dict() for item in self.evidence]

    @property
    def failure_rate(self) -> float:
        return self.rows_failed / self.rows_scanned if self.rows_scanned else 0.0


@runtime_checkable
class Check(Protocol):
    """A single data quality check."""

    check_id: str
    failure_category: FailureCategory

    def run(self, context: CheckContext) -> CheckResult:
        """Evaluate the context and report what was found."""
        ...


def _jsonable(value: Any) -> Any:
    """Keep evidence JSON-serialisable and small.

    Quality results are stored as JSONB; echoing a whole row back would make
    the evidence column the largest thing in the database.
    """
    if value is None or isinstance(value, bool | int | float):
        return value
    if isinstance(value, Decimal):
        return str(value)
    text = str(value)
    return text if len(text) <= 200 else text[:197] + "..."
