"""Records produced by recovery and verification.

Recovery and verification are kept apart deliberately. A recovery run says
what a repair *did*; a verification run says whether the data is *correct*
afterwards. Collapsing them is how "the job exited zero" comes to be reported
as "the data is fine", which is the specific dishonesty this project exists to
avoid.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4


class RecoveryStrategyName(StrEnum):
    """The repairs DataTrust knows how to perform."""

    REPLAY_BATCH = "replay_batch"
    """Re-process a recorded offset range from immutable raw evidence."""

    DEDUPLICATE = "deduplicate"
    """Collapse repeated events. A no-op when the unique constraint already
    absorbed them, which is the normal case."""

    REBUILD_PARTITION = "rebuild_partition"
    """Recompute a curated partition from trusted sources."""

    RETRY = "retry"
    """Re-run a transiently failed step, bounded by policy."""


@dataclass(slots=True)
class RecoveryOutcome:
    """What one repair attempt did."""

    incident_id: UUID
    strategy: RecoveryStrategyName
    attempt: int
    run_id: UUID = field(default_factory=uuid4)
    succeeded: bool | None = None
    records_replayed: int = 0
    records_repaired: int = 0
    records_skipped: int = 0
    duplicates_prevented: int = 0
    error_type: str | None = None
    error_message: str | None = None
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    finished_at: datetime | None = None
    duration_ms: int | None = None

    def finish(self, *, succeeded: bool, error: Exception | None = None) -> None:
        self.succeeded = succeeded
        self.finished_at = datetime.now(UTC)
        self.duration_ms = int((self.finished_at - self.started_at).total_seconds() * 1000)
        if error is not None:
            self.error_type = type(error).__name__
            self.error_message = str(error)[:500]

    @property
    def is_finished(self) -> bool:
        return self.succeeded is not None


@dataclass(frozen=True, slots=True)
class VerificationCheck:
    """One assertion made about the repaired data."""

    name: str
    level: str
    """``record`` or ``aggregate``."""

    passed: bool
    expected: Any = None
    observed: Any = None
    message: str = ""

    def as_evidence(self) -> dict[str, Any]:
        return {
            "field_path": self.name,
            "message": self.message or f"{self.name} {'passed' if self.passed else 'failed'}",
            "error_type": f"{self.level}_level_{'ok' if self.passed else 'mismatch'}",
            "observed": _small(self.observed),
            "expected": _small(self.expected),
        }


@dataclass(slots=True)
class VerificationOutcome:
    """An independent assessment of whether the data is correct again.

    Both levels must hold. Matching row counts with wrong sums is still broken
    data, and correct sums over missing rows is too, so neither alone is
    allowed to stand in for the other. The database enforces the same rule.
    """

    incident_id: UUID
    recovery_run_id: UUID | None = None
    verification_id: UUID = field(default_factory=uuid4)
    checks: list[VerificationCheck] = field(default_factory=list)
    verified_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    duration_ms: int | None = None

    def add(self, check: VerificationCheck) -> None:
        self.checks.append(check)

    @property
    def record_level_passed(self) -> bool:
        levels = [check for check in self.checks if check.level == "record"]
        return all(check.passed for check in levels) if levels else False

    @property
    def aggregate_level_passed(self) -> bool:
        levels = [check for check in self.checks if check.level == "aggregate"]
        return all(check.passed for check in levels) if levels else False

    @property
    def passed(self) -> bool:
        return self.record_level_passed and self.aggregate_level_passed

    @property
    def checks_run(self) -> int:
        return len(self.checks)

    @property
    def checks_failed(self) -> int:
        return sum(1 for check in self.checks if not check.passed)

    @property
    def evidence(self) -> list[dict[str, Any]]:
        """Evidence for the failures only.

        A passing verification stores none, matching the database constraint
        that evidence is required exactly when something failed.
        """
        return [check.as_evidence() for check in self.checks if not check.passed]


def _small(value: Any) -> Any:
    if value is None or isinstance(value, bool | int | float):
        return value
    text = str(value)
    return text if len(text) <= 200 else text[:197] + "..."
