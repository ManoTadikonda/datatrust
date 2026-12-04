"""Orchestrates a repair: eligibility, attempt, verification, resolution.

The sequence is fixed and the order is the point:

1. Refuse ineligible incidents outright. Policy is checked before anything
   touches data, not after.
2. Take a bounded attempt. Exhausted attempts land in FAILED, never a loop.
3. Run the strategy.
4. Verify **independently**, against immutable raw evidence.
5. Resolve only if verification passed. Otherwise retry if attempts remain,
   else FAILED.

Step 5 is why ``RESOLVED`` means something here. A recovery job finishing is
not a resolution; the database agrees, and refuses the row either way.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from datatrust.config import Settings, get_settings
from datatrust.errors import RecoveryNotEligibleError, VerificationFailedError
from datatrust.incidents.models import Incident
from datatrust.incidents.state import IncidentState
from datatrust.logging import get_logger
from datatrust.recovery.models import (
    RecoveryOutcome,
    RecoveryStrategyName,
    VerificationOutcome,
)
from datatrust.recovery.strategies import RecoverySource, strategy_for
from datatrust.recovery.verification import verify_against_source

logger = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class RecoveryResult:
    """Everything one pass through the engine produced."""

    incident: Incident
    recovery: RecoveryOutcome | None
    verification: VerificationOutcome | None
    resolved: bool
    reason: str

    @property
    def attempts_used(self) -> int:
        return self.incident.recovery_attempts


class RecoveryEngine:
    """Repairs eligible incidents and proves the repair worked."""

    def __init__(
        self,
        source: RecoverySource,
        *,
        settings: Settings | None = None,
        actor: str = "recovery-engine",
    ) -> None:
        self._source = source
        self._settings = settings or get_settings()
        self._actor = actor

    # -- eligibility --------------------------------------------------------

    def ensure_eligible(self, incident: Incident) -> str:
        """Raise unless this incident may be repaired automatically."""
        if incident.recovery_eligible is not True:
            msg = (
                f"incident {incident.incident_id} "
                f"({incident.failure_category.value}) is not eligible for "
                "automatic recovery"
            )
            raise RecoveryNotEligibleError(msg)
        if incident.recovery_strategy is None:
            msg = f"incident {incident.incident_id} has no recovery strategy"
            raise RecoveryNotEligibleError(msg)
        if incident.state not in {
            IncidentState.RECOVERING,
            IncidentState.QUARANTINED,
            IncidentState.MANUAL_REVIEW,
            IncidentState.VERIFYING,
        }:
            msg = (
                f"incident {incident.incident_id} is in {incident.state.value}; "
                "recovery can only start from QUARANTINED, RECOVERING, "
                "VERIFYING or MANUAL_REVIEW"
            )
            raise RecoveryNotEligibleError(msg)
        return incident.recovery_strategy

    # -- the pass -----------------------------------------------------------

    def recover(self, incident: Incident) -> RecoveryResult:
        """Attempt one repair and verify it."""
        strategy_name = self.ensure_eligible(incident)

        # Bounded before anything else runs, so an exhausted incident cannot
        # perform work it is not allowed to repeat.
        try:
            attempt = incident.begin_recovery_attempt(
                max_attempts=self._settings.recovery_max_attempts
            )
        except PermissionError as exc:
            self._fail(incident, reason=str(exc))
            return RecoveryResult(
                incident=incident,
                recovery=None,
                verification=None,
                resolved=False,
                reason=str(exc),
            )

        if incident.state is not IncidentState.RECOVERING:
            incident.transition_to(
                IncidentState.RECOVERING,
                actor=self._actor,
                reason=f"attempt {attempt} using {strategy_name}",
            )

        strategy = strategy_for(strategy_name)
        outcome = RecoveryOutcome(
            incident_id=incident.incident_id,
            strategy=RecoveryStrategyName(strategy_name),
            attempt=attempt,
        )

        partitions = list(incident.affected_partitions)
        try:
            outcome = strategy.execute(
                outcome,
                dataset=incident.dataset,
                partitions=partitions,
                source=self._source,
            )
            outcome.finish(succeeded=True)
        except Exception as exc:
            outcome.finish(succeeded=False, error=exc)
            logger.error(
                "recovery_attempt_failed",
                incident_id=str(incident.incident_id),
                strategy=str(strategy_name),
                attempt=attempt,
                error_type=outcome.error_type,
                exc_info=True,
            )
            return self._after_failure(
                incident,
                outcome,
                reason=f"recovery attempt {attempt} failed: {outcome.error_message}",
            )

        incident.transition_to(
            IncidentState.VERIFYING,
            actor=self._actor,
            reason=f"attempt {attempt} finished; verifying independently",
        )

        verification = self.verify(incident, outcome, partitions=partitions)
        incident.record_verification(
            passed=verification.passed, verification_run_id=verification.verification_id
        )

        if not verification.passed:
            return self._after_failure(
                incident,
                outcome,
                reason=(
                    f"verification failed: {verification.checks_failed} of "
                    f"{verification.checks_run} checks did not pass"
                ),
                verification=verification,
            )

        incident.transition_to(
            IncidentState.RESOLVED,
            actor=self._actor,
            reason=(
                f"verified: {verification.checks_run} checks passed at record and aggregate level"
            ),
        )
        logger.info(
            "incident_resolved",
            incident_id=str(incident.incident_id),
            strategy=str(strategy_name),
            attempt=attempt,
            records_repaired=outcome.records_repaired,
            duplicates_prevented=outcome.duplicates_prevented,
        )
        return RecoveryResult(
            incident=incident,
            recovery=outcome,
            verification=verification,
            resolved=True,
            reason="verified and resolved",
        )

    def verify(
        self,
        incident: Incident,
        outcome: RecoveryOutcome,
        *,
        partitions: Sequence[str],
    ) -> VerificationOutcome:
        """Reconcile the repaired dataset against immutable raw evidence."""
        source_rows: list[dict[str, Any]] = self._source.raw_events_for(
            dataset=incident.dataset, partitions=partitions
        )
        recovered_rows: list[dict[str, Any]] = self._source.curated_rows_for(
            dataset=incident.dataset, partitions=partitions
        )
        return verify_against_source(
            incident_id=incident.incident_id,
            recovered=recovered_rows,
            source=source_rows,
            recovery_run_id=outcome.run_id,
        )

    def recover_until_resolved(self, incident: Incident) -> RecoveryResult:
        """Retry within the configured bound until resolved or exhausted."""
        result = self.recover(incident)
        while not result.resolved and incident.is_open:
            if incident.recovery_attempts >= self._settings.recovery_max_attempts:
                break
            result = self.recover(incident)
        return result

    # -- failure handling ---------------------------------------------------

    def _after_failure(
        self,
        incident: Incident,
        outcome: RecoveryOutcome,
        *,
        reason: str,
        verification: VerificationOutcome | None = None,
    ) -> RecoveryResult:
        """Decide whether another attempt is allowed, or give up."""
        exhausted = incident.recovery_attempts >= self._settings.recovery_max_attempts
        if exhausted:
            self._fail(incident, reason=f"{reason}; attempts exhausted")
        elif incident.state is not IncidentState.RECOVERING:
            # Back to RECOVERING so the next attempt starts from a legal state.
            #
            # Guarded, because a strategy that fails before the VERIFYING
            # transition leaves the incident already in RECOVERING, and a
            # self-transition is illegal. Without this the engine raised
            # instead of retrying — the opposite of what a retry path is for.
            incident.transition_to(
                IncidentState.RECOVERING,
                actor=self._actor,
                reason=f"{reason}; {self._remaining(incident)} attempt(s) remain",
            )
        return RecoveryResult(
            incident=incident,
            recovery=outcome,
            verification=verification,
            resolved=False,
            reason=reason,
        )

    def _fail(self, incident: Incident, *, reason: str) -> None:
        if incident.state is not IncidentState.FAILED and incident.is_open:
            incident.transition_to(IncidentState.FAILED, actor=self._actor, reason=reason)
        logger.warning(
            "incident_failed",
            incident_id=str(incident.incident_id),
            attempts=incident.recovery_attempts,
            reason=reason,
        )

    def _remaining(self, incident: Incident) -> int:
        return max(self._settings.recovery_max_attempts - incident.recovery_attempts, 0)


def require_verified(incident: Incident) -> None:
    """Raise unless an incident's resolution is backed by verification."""
    if incident.state is IncidentState.RESOLVED and incident.verification_passed is not True:
        msg = f"incident {incident.incident_id} is RESOLVED without passing verification"
        raise VerificationFailedError(msg)
