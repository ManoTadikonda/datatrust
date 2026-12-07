"""What a Failure Lab scenario reports.

Every field here is filled from observed system state. Nothing is hardcoded,
and a scenario that cannot determine an outcome reports ``INCONCLUSIVE``
rather than guessing — a lab that always prints PASS teaches nothing and is
worse than no lab at all.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class ScenarioStatus(StrEnum):
    PASSED = "PASSED"
    """The system behaved as the scenario predicted."""

    FAILED = "FAILED"
    """The system did not behave as predicted. The prediction stands."""

    INCONCLUSIVE = "INCONCLUSIVE"
    """The scenario could not establish an outcome either way."""

    ERRORED = "ERRORED"
    """The scenario itself broke before it could assess anything."""


@dataclass(frozen=True, slots=True)
class Assertion:
    """One thing the scenario predicted, and what actually happened."""

    description: str
    expected: Any
    observed: Any
    passed: bool

    def render(self) -> str:
        mark = "ok" if self.passed else "FAIL"
        return (
            f"[{mark}] {self.description}: expected {self.expected!r}, observed {self.observed!r}"
        )


@dataclass
class ScenarioResult:
    """The full record of one scenario run."""

    scenario_id: str
    name: str
    expected_behaviour: str
    recovery_policy: str
    status: ScenarioStatus = ScenarioStatus.INCONCLUSIVE
    assertions: list[Assertion] = field(default_factory=list)
    detection_evidence: list[dict[str, Any]] = field(default_factory=list)
    incident_state: str | None = None
    incident_trail: list[str] = field(default_factory=list)
    recovery_attempted: bool = False
    recovery_succeeded: bool | None = None
    records_repaired: int = 0
    duplicates_prevented: int = 0
    verification_passed: bool | None = None
    notes: list[str] = field(default_factory=list)
    duration_ms: int | None = None
    ran_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    error: str | None = None

    def expect(self, description: str, *, expected: Any, observed: Any) -> Assertion:
        """Record a prediction and whether the system met it."""
        assertion = Assertion(
            description=description,
            expected=expected,
            observed=observed,
            passed=expected == observed,
        )
        self.assertions.append(assertion)
        return assertion

    def expect_true(self, description: str, *, observed: Any) -> Assertion:
        return self.expect(description, expected=True, observed=bool(observed))

    def note(self, message: str) -> None:
        self.notes.append(message)

    def finalise(self) -> ScenarioResult:
        """Derive status from the assertions actually made."""
        if self.error is not None:
            self.status = ScenarioStatus.ERRORED
        elif not self.assertions:
            # No prediction was tested, so nothing was demonstrated.
            self.status = ScenarioStatus.INCONCLUSIVE
        elif all(assertion.passed for assertion in self.assertions):
            self.status = ScenarioStatus.PASSED
        else:
            self.status = ScenarioStatus.FAILED
        return self

    @property
    def failed_assertions(self) -> list[Assertion]:
        return [assertion for assertion in self.assertions if not assertion.passed]

    def summary(self) -> str:
        passed = sum(1 for assertion in self.assertions if assertion.passed)
        return (
            f"{self.scenario_id} {self.name}: {self.status.value} ({passed}/{len(self.assertions)})"
        )
