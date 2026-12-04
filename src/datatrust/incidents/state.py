"""The incident state machine.

Transitions are data, not scattered ``if`` statements, so the legal graph can
be inspected, tested, and compared against the SQL enum. An illegal transition
raises rather than warning: an incident that slid sideways into ``RESOLVED``
is precisely the failure this project exists to prevent, and a warning in a
log is not a control.

The graph mirrors PLAN.md:

    DETECTED -> TRIAGED -> QUARANTINED -> RECOVERING -> VERIFYING -> RESOLVED

with ``FAILED`` and ``MANUAL_REVIEW`` reachable from the working states.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum

from datatrust.errors import IllegalStateTransitionError


class IncidentState(StrEnum):
    """Mirrors ``datatrust.incident_state`` in the SQL schema."""

    DETECTED = "DETECTED"
    """Something failed a check. Nothing has been assessed yet."""

    TRIAGED = "TRIAGED"
    """Severity and recovery eligibility have been decided."""

    QUARANTINED = "QUARANTINED"
    """The bad records are isolated and cannot reach trusted datasets."""

    RECOVERING = "RECOVERING"
    """A repair is running."""

    VERIFYING = "VERIFYING"
    """The repair finished; its result is being checked independently."""

    RESOLVED = "RESOLVED"
    """Verification passed. The only state that means the data is trustworthy."""

    FAILED = "FAILED"
    """Recovery was attempted and cannot succeed without intervention."""

    MANUAL_REVIEW = "MANUAL_REVIEW"
    """A human must decide. Policy forbids repairing this automatically."""


#: States from which no transition is legal.
TERMINAL_STATES: frozenset[IncidentState] = frozenset(
    {IncidentState.RESOLVED, IncidentState.FAILED}
)

#: The complete legal transition graph.
LEGAL_TRANSITIONS: dict[IncidentState, frozenset[IncidentState]] = {
    IncidentState.DETECTED: frozenset(
        {IncidentState.TRIAGED, IncidentState.MANUAL_REVIEW, IncidentState.FAILED}
    ),
    IncidentState.TRIAGED: frozenset(
        {
            IncidentState.QUARANTINED,
            # Not every failure quarantines records; a corrupted downstream
            # partition is rebuilt from trusted sources with nothing to isolate.
            IncidentState.RECOVERING,
            IncidentState.MANUAL_REVIEW,
            IncidentState.FAILED,
        }
    ),
    IncidentState.QUARANTINED: frozenset(
        {IncidentState.RECOVERING, IncidentState.MANUAL_REVIEW, IncidentState.FAILED}
    ),
    IncidentState.RECOVERING: frozenset(
        {IncidentState.VERIFYING, IncidentState.MANUAL_REVIEW, IncidentState.FAILED}
    ),
    IncidentState.VERIFYING: frozenset(
        {
            IncidentState.RESOLVED,
            # Verification failing is not the end: policy may allow another
            # bounded attempt. The attempt counter, not this graph, stops it.
            IncidentState.RECOVERING,
            IncidentState.MANUAL_REVIEW,
            IncidentState.FAILED,
        }
    ),
    IncidentState.MANUAL_REVIEW: frozenset(
        {
            # A human may authorise a repair, or close it out as unfixable.
            IncidentState.RECOVERING,
            IncidentState.FAILED,
        }
    ),
    IncidentState.RESOLVED: frozenset(),
    IncidentState.FAILED: frozenset(),
}


@dataclass(frozen=True, slots=True)
class Transition:
    """One state change, with who did it and why.

    ``reason`` is required. A transition with no explanation is unauditable,
    which defeats the point of recording it at all.
    """

    from_state: IncidentState | None
    to_state: IncidentState
    actor: str
    reason: str
    occurred_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    def __post_init__(self) -> None:
        if not self.reason.strip():
            msg = "a transition must carry a reason"
            raise ValueError(msg)
        if not self.actor.strip():
            msg = "a transition must name an actor"
            raise ValueError(msg)
        if self.from_state == self.to_state:
            msg = f"transition does not move: {self.to_state}"
            raise ValueError(msg)


def is_legal(current: IncidentState, requested: IncidentState) -> bool:
    """Is moving from ``current`` to ``requested`` allowed?"""
    return requested in LEGAL_TRANSITIONS.get(current, frozenset())


def assert_transition(current: IncidentState, requested: IncidentState) -> None:
    """Raise unless the transition is legal."""
    if not is_legal(current, requested):
        raise IllegalStateTransitionError(current.value, requested.value)


def reachable_from(state: IncidentState) -> frozenset[IncidentState]:
    """States reachable in one step."""
    return LEGAL_TRANSITIONS.get(state, frozenset())


def is_terminal(state: IncidentState) -> bool:
    return state in TERMINAL_STATES
