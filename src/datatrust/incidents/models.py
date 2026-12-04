"""Incident records and the rules that govern their lifecycle in memory.

The database enforces the same invariants with CHECK constraints. Both exist
on purpose: the constraint is the guarantee, and this is the clear error
message that stops a bug reaching the constraint in the first place.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from datatrust.enums import FailureCategory, Severity
from datatrust.errors import IllegalStateTransitionError
from datatrust.incidents.state import (
    IncidentState,
    Transition,
    assert_transition,
    is_terminal,
)


@dataclass(slots=True)
class Incident:
    """A detected data failure and everything known about it."""

    failure_category: FailureCategory
    dataset: str
    severity: Severity = Severity.MEDIUM
    incident_id: UUID = field(default_factory=uuid4)
    state: IncidentState = IncidentState.DETECTED
    affected_partitions: list[str] = field(default_factory=list)
    affected_record_count: int = 0
    quality_check_id: str | None = None
    evidence: list[dict[str, Any]] = field(default_factory=list)
    recovery_eligible: bool | None = None
    recovery_strategy: str | None = None
    recovery_attempts: int = 0
    scenario_id: str | None = None
    detected_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    resolved_at: datetime | None = None
    verification_passed: bool | None = None
    verification_run_id: UUID | None = None
    notes: str | None = None
    transitions: list[Transition] = field(default_factory=list)

    def __post_init__(self) -> None:
        if self.affected_record_count < 0:
            msg = "affected_record_count cannot be negative"
            raise ValueError(msg)

    # -- lifecycle ----------------------------------------------------------

    def transition_to(
        self,
        requested: IncidentState,
        *,
        actor: str,
        reason: str,
    ) -> Transition:
        """Move to a new state, recording an audit entry.

        Raises :class:`IllegalStateTransitionError` if the move is not in the
        legal graph, and refuses ``RESOLVED`` without passing verification.
        """
        if is_terminal(self.state):
            raise IllegalStateTransitionError(self.state.value, requested.value)

        assert_transition(self.state, requested)

        if requested is IncidentState.RESOLVED and self.verification_passed is not True:
            # The claim "resolved" means "checked and correct", not "the
            # recovery job exited zero". Without passing verification there is
            # no basis for it.
            msg = (
                f"incident {self.incident_id} cannot be RESOLVED: "
                f"verification_passed is {self.verification_passed!r}"
            )
            raise IllegalStateTransitionError(self.state.value, requested.value) from ValueError(
                msg
            )

        transition = Transition(
            from_state=self.state,
            to_state=requested,
            actor=actor,
            reason=reason,
        )
        self.transitions.append(transition)
        self.state = requested
        if requested is IncidentState.RESOLVED:
            self.resolved_at = transition.occurred_at
        return transition

    def record_verification(self, *, passed: bool, verification_run_id: UUID | None = None) -> None:
        """Attach a verification outcome.

        Separate from the state change so that a verification can be recorded
        and then acted on, rather than a caller asserting both at once.
        """
        self.verification_passed = passed
        self.verification_run_id = verification_run_id

    def begin_recovery_attempt(self, *, max_attempts: int) -> int:
        """Increment the attempt counter, refusing to exceed the bound.

        Unbounded retries are explicitly forbidden by the project's quality
        bar: a repair that cannot succeed should land in FAILED, not loop.
        """
        if self.recovery_eligible is False:
            msg = f"incident {self.incident_id} is not eligible for recovery"
            raise PermissionError(msg)
        if self.recovery_attempts >= max_attempts:
            msg = (
                f"incident {self.incident_id} has exhausted its {max_attempts} recovery attempt(s)"
            )
            raise PermissionError(msg)
        self.recovery_attempts += 1
        return self.recovery_attempts

    @property
    def is_open(self) -> bool:
        return not is_terminal(self.state)

    @property
    def is_trustworthy(self) -> bool:
        """Does this incident still cast doubt on its dataset?"""
        return self.state is IncidentState.RESOLVED

    @property
    def state_history(self) -> list[str]:
        return [transition.to_state.value for transition in self.transitions]
