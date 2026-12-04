"""Incident lifecycle: states, legal transitions, and the audit trail."""

from datatrust.incidents.manager import (
    DEFAULT_STRATEGIES,
    NEVER_AUTO_RECOVER,
    QUARANTINABLE,
    IncidentManager,
    TriageDecision,
)
from datatrust.incidents.models import Incident, Severity
from datatrust.incidents.state import (
    LEGAL_TRANSITIONS,
    TERMINAL_STATES,
    IncidentState,
    Transition,
    assert_transition,
    is_legal,
    reachable_from,
)

__all__ = [
    "DEFAULT_STRATEGIES",
    "LEGAL_TRANSITIONS",
    "NEVER_AUTO_RECOVER",
    "QUARANTINABLE",
    "TERMINAL_STATES",
    "Incident",
    "IncidentManager",
    "IncidentState",
    "Severity",
    "Transition",
    "TriageDecision",
    "assert_transition",
    "is_legal",
    "reachable_from",
]
