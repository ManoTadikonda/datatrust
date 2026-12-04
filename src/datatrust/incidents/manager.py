"""Turns failed quality checks into triaged incidents.

This is where policy lives. Checks report what they found; the manager decides
severity, whether a repair may be attempted automatically, and which strategy
applies. Keeping that separation means a threshold change is a config edit and
a policy change is a code review.

One rule is absolute and tested: categories marked ineligible in configuration
are never auto-repaired. Financial reconciliation and schema drift both fall
under it, because choosing between two disagreeing totals, or deciding what a
newly appeared field means, are human judgements.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from datatrust.enums import FailureCategory, Severity
from datatrust.incidents.models import Incident
from datatrust.incidents.state import IncidentState
from datatrust.logging import get_logger
from datatrust.quality.base import CheckResult
from datatrust.quality.config import CheckConfig, QualityConfig
from datatrust.quality.engine import EvaluationReport

logger = get_logger(__name__)

#: Categories that must never be repaired without a human decision, whatever
#: the configuration says. Configuration can add to this set but not remove
#: from it — a mis-edited YAML file must not be able to authorise automatic
#: changes to financial records.
NEVER_AUTO_RECOVER: frozenset[FailureCategory] = frozenset(
    {
        FailureCategory.FINANCIAL_RECONCILIATION,
        FailureCategory.SCHEMA_DRIFT,
    }
)

#: Default repair strategy per category, used when configuration is silent.
DEFAULT_STRATEGIES: dict[FailureCategory, str] = {
    FailureCategory.DUPLICATE_EVENT: "deduplicate",
    FailureCategory.LATE_ARRIVING_DATA: "rebuild_partition",
    FailureCategory.DOWNSTREAM_CORRUPTION: "rebuild_partition",
    FailureCategory.PROCESSING_FAILURE: "replay_batch",
    FailureCategory.CONSUMER_INTERRUPTION: "replay_batch",
}


#: Categories whose bad records are physically isolated by ingestion, so the
#: incident genuinely passes through QUARANTINED on its way to wherever it
#: ends up. Recording that is not cosmetic: an operator asking "is the bad
#: data still reachable from my trusted tables?" reads this state to answer it.
QUARANTINABLE: frozenset[FailureCategory] = frozenset(
    {
        FailureCategory.MISSING_REQUIRED_FIELD,
        FailureCategory.NULL_VIOLATION,
        FailureCategory.RANGE_VIOLATION,
        FailureCategory.REFERENTIAL_INTEGRITY,
        FailureCategory.SCHEMA_DRIFT,
    }
)


@dataclass(frozen=True, slots=True)
class TriageDecision:
    """The outcome of assessing one failed check.

    ``path`` is the full route out of DETECTED, not just the destination. An
    incident whose records were quarantined and then escalated to a human
    should show both steps in its audit trail; collapsing them loses the fact
    that the data was ever isolated.
    """

    severity: Severity
    recovery_eligible: bool
    recovery_strategy: str | None
    path: tuple[IncidentState, ...]
    reason: str

    @property
    def next_state(self) -> IncidentState:
        """Where the incident ends up."""
        return self.path[-1]


class IncidentManager:
    """Creates and triages incidents from quality results."""

    def __init__(self, config: QualityConfig, *, actor: str = "quality-engine") -> None:
        self._config = config
        self._actor = actor

    # -- creation -----------------------------------------------------------

    def from_report(
        self, report: EvaluationReport, *, scenario_id: str | None = None
    ) -> list[Incident]:
        """Create one triaged incident per failed check."""
        return [self.from_result(result, scenario_id=scenario_id) for result in report.failures]

    def from_result(self, result: CheckResult, *, scenario_id: str | None = None) -> Incident:
        """Create and triage an incident for a single failed check."""
        if result.passed:
            msg = f"check {result.check_id} passed; there is nothing to raise"
            raise ValueError(msg)

        entry = self._config.by_id(result.check_id)
        incident = Incident(
            failure_category=result.failure_category,
            dataset=result.dataset,
            severity=entry.severity,
            affected_partitions=[result.partition_key] if result.partition_key else [],
            affected_record_count=result.rows_failed,
            quality_check_id=result.check_id,
            evidence=result.evidence_dicts,
            scenario_id=scenario_id,
        )
        self.triage(incident, entry)
        return incident

    # -- triage -------------------------------------------------------------

    def decide(self, incident: Incident, entry: CheckConfig) -> TriageDecision:
        """Work out severity, eligibility, and the route out of DETECTED."""
        severity = self._escalate(incident, entry)
        quarantines = incident.failure_category in QUARANTINABLE

        def route(final: IncidentState) -> tuple[IncidentState, ...]:
            """Pass through QUARANTINED when the records really are isolated."""
            if quarantines and final is not IncidentState.QUARANTINED:
                return (IncidentState.TRIAGED, IncidentState.QUARANTINED, final)
            return (IncidentState.TRIAGED, final)

        if incident.failure_category in NEVER_AUTO_RECOVER:
            return TriageDecision(
                severity=severity,
                recovery_eligible=False,
                recovery_strategy=None,
                path=route(IncidentState.MANUAL_REVIEW),
                reason=(
                    f"{incident.failure_category.value} requires a human decision; "
                    "automatic repair is forbidden by policy"
                ),
            )

        configured = entry.recovery_eligible
        if configured is False:
            return TriageDecision(
                severity=severity,
                recovery_eligible=False,
                recovery_strategy=None,
                path=route(IncidentState.MANUAL_REVIEW),
                reason=f"configuration marks {entry.check_id} ineligible for recovery",
            )

        strategy = entry.recovery_strategy or DEFAULT_STRATEGIES.get(incident.failure_category)
        if strategy is None:
            # No known way to repair this automatically. For a quarantinable
            # category that is the expected outcome, not a gap: the records are
            # isolated and a corrected version has to be republished upstream.
            return TriageDecision(
                severity=severity,
                recovery_eligible=False,
                recovery_strategy=None,
                path=route(IncidentState.MANUAL_REVIEW),
                reason=(
                    "records are isolated; a corrected version must be republished upstream"
                    if quarantines
                    else f"no recovery strategy is defined for {incident.failure_category.value}"
                ),
            )

        return TriageDecision(
            severity=severity,
            recovery_eligible=True,
            recovery_strategy=strategy,
            path=route(IncidentState.RECOVERING),
            reason=f"eligible for automatic recovery via {strategy}",
        )

    def triage(self, incident: Incident, entry: CheckConfig | None = None) -> TriageDecision:
        """Apply a triage decision to an incident, moving it out of DETECTED."""
        if incident.state is not IncidentState.DETECTED:
            msg = f"incident {incident.incident_id} has already been triaged"
            raise ValueError(msg)

        entry = entry or self._config.by_id(incident.quality_check_id or "")
        decision = self.decide(incident, entry)

        incident.severity = decision.severity
        incident.recovery_eligible = decision.recovery_eligible
        incident.recovery_strategy = decision.recovery_strategy

        # Walk every step of the route, not just the destination. The audit
        # trail should show that an assessment happened and, where it applies,
        # that the bad records were isolated on the way.
        for state in decision.path:
            incident.transition_to(state, actor=self._actor, reason=decision.reason)

        logger.info(
            "incident_triaged",
            incident_id=str(incident.incident_id),
            category=incident.failure_category.value,
            severity=incident.severity.value,
            state=incident.state.value,
            recovery_eligible=incident.recovery_eligible,
            strategy=incident.recovery_strategy,
        )
        return decision

    def _escalate(self, incident: Incident, entry: CheckConfig) -> Severity:
        """Raise severity when the blast radius is large.

        A configured severity describes the *kind* of failure; how much data it
        touched is only known at detection time.
        """
        severity = entry.severity
        threshold = int(entry.config.get("escalate_above_rows", 1000))
        if incident.affected_record_count >= threshold and severity is not Severity.CRITICAL:
            order = [Severity.LOW, Severity.MEDIUM, Severity.HIGH, Severity.CRITICAL]
            return order[min(order.index(severity) + 1, len(order) - 1)]
        return severity


def summarise(incidents: list[Incident]) -> dict[str, Any]:
    """A compact view for logs and the dashboard."""
    return {
        "total": len(incidents),
        "open": sum(1 for incident in incidents if incident.is_open),
        "manual_review": sum(
            1 for incident in incidents if incident.state is IncidentState.MANUAL_REVIEW
        ),
        "auto_recoverable": sum(1 for incident in incidents if incident.recovery_eligible),
        "by_severity": {
            severity.value: sum(1 for i in incidents if i.severity is severity)
            for severity in Severity
        },
        "generated_at": datetime.now(UTC).isoformat(),
    }
