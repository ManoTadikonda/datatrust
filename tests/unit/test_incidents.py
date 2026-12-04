"""Incident state machine, lifecycle rules, and triage policy."""

from __future__ import annotations

from itertools import pairwise

import pytest

from datatrust.enums import FailureCategory, Severity
from datatrust.errors import IllegalStateTransitionError
from datatrust.incidents import (
    LEGAL_TRANSITIONS,
    NEVER_AUTO_RECOVER,
    TERMINAL_STATES,
    Incident,
    IncidentManager,
    IncidentState,
    Transition,
    is_legal,
)
from datatrust.quality.base import CheckResult, Evidence
from datatrust.quality.config import load_config

pytestmark = pytest.mark.unit


@pytest.fixture
def config():
    return load_config()


@pytest.fixture
def manager(config) -> IncidentManager:
    return IncidentManager(config)


def _incident(category=FailureCategory.DUPLICATE_EVENT, **kwargs) -> Incident:
    return Incident(
        failure_category=category,
        dataset="analytics.fact_orders",
        quality_check_id=kwargs.pop("check_id", "duplicate_business_key"),
        **kwargs,
    )


def _failed_result(check_id: str, category: FailureCategory, rows_failed: int = 3) -> CheckResult:
    return CheckResult(
        check_id=check_id,
        dataset="analytics.fact_orders",
        passed=False,
        failure_category=category,
        evidence=[Evidence("f", "broken", "test")],
        rows_scanned=100,
        rows_failed=rows_failed,
    )


class TestStateGraph:
    def test_every_state_appears_in_the_graph(self) -> None:
        assert set(LEGAL_TRANSITIONS) == set(IncidentState)

    def test_terminal_states_have_no_exits(self) -> None:
        for state in TERMINAL_STATES:
            assert LEGAL_TRANSITIONS[state] == frozenset()

    def test_resolved_is_terminal(self) -> None:
        assert IncidentState.RESOLVED in TERMINAL_STATES

    def test_the_happy_path_is_connected(self) -> None:
        """DETECTED through RESOLVED must actually be walkable."""
        path = [
            IncidentState.DETECTED,
            IncidentState.TRIAGED,
            IncidentState.QUARANTINED,
            IncidentState.RECOVERING,
            IncidentState.VERIFYING,
            IncidentState.RESOLVED,
        ]
        for current, following in pairwise(path):
            assert is_legal(current, following), f"{current} -> {following}"

    def test_detected_cannot_jump_to_resolved(self) -> None:
        assert not is_legal(IncidentState.DETECTED, IncidentState.RESOLVED)

    def test_verifying_may_retry_recovery(self) -> None:
        """Failed verification is not the end; the attempt counter bounds it."""
        assert is_legal(IncidentState.VERIFYING, IncidentState.RECOVERING)

    def test_manual_review_can_authorise_a_repair(self) -> None:
        assert is_legal(IncidentState.MANUAL_REVIEW, IncidentState.RECOVERING)

    def test_manual_review_cannot_resolve_directly(self) -> None:
        """Even a human decision needs verification evidence."""
        assert not is_legal(IncidentState.MANUAL_REVIEW, IncidentState.RESOLVED)


class TestTransitionRecord:
    def test_reason_is_required(self) -> None:
        with pytest.raises(ValueError, match="must carry a reason"):
            Transition(IncidentState.DETECTED, IncidentState.TRIAGED, "me", "  ")

    def test_actor_is_required(self) -> None:
        with pytest.raises(ValueError, match="must name an actor"):
            Transition(IncidentState.DETECTED, IncidentState.TRIAGED, "", "because")

    def test_a_transition_must_move(self) -> None:
        with pytest.raises(ValueError, match="does not move"):
            Transition(IncidentState.TRIAGED, IncidentState.TRIAGED, "me", "because")


class TestIncidentLifecycle:
    def test_illegal_transition_raises(self) -> None:
        incident = _incident()
        with pytest.raises(IllegalStateTransitionError):
            incident.transition_to(IncidentState.RESOLVED, actor="me", reason="skip ahead")

    def test_legal_transition_records_an_audit_entry(self) -> None:
        incident = _incident()
        incident.transition_to(IncidentState.TRIAGED, actor="me", reason="assessed")
        assert incident.state is IncidentState.TRIAGED
        assert incident.transitions[-1].reason == "assessed"
        assert incident.transitions[-1].from_state is IncidentState.DETECTED

    def test_resolution_requires_passing_verification(self) -> None:
        """The invariant that keeps the dashboard honest."""
        incident = _incident()
        for state in (
            IncidentState.TRIAGED,
            IncidentState.RECOVERING,
            IncidentState.VERIFYING,
        ):
            incident.transition_to(state, actor="me", reason="step")

        with pytest.raises(IllegalStateTransitionError):
            incident.transition_to(IncidentState.RESOLVED, actor="me", reason="done")

    def test_failed_verification_still_blocks_resolution(self) -> None:
        incident = _incident()
        for state in (
            IncidentState.TRIAGED,
            IncidentState.RECOVERING,
            IncidentState.VERIFYING,
        ):
            incident.transition_to(state, actor="me", reason="step")
        incident.record_verification(passed=False)

        with pytest.raises(IllegalStateTransitionError):
            incident.transition_to(IncidentState.RESOLVED, actor="me", reason="done")

    def test_passing_verification_permits_resolution(self) -> None:
        incident = _incident()
        for state in (
            IncidentState.TRIAGED,
            IncidentState.RECOVERING,
            IncidentState.VERIFYING,
        ):
            incident.transition_to(state, actor="me", reason="step")
        incident.record_verification(passed=True)
        incident.transition_to(IncidentState.RESOLVED, actor="me", reason="verified")

        assert incident.state is IncidentState.RESOLVED
        assert incident.resolved_at is not None
        assert incident.is_trustworthy

    def test_terminal_incidents_cannot_move(self) -> None:
        incident = _incident()
        incident.transition_to(IncidentState.TRIAGED, actor="me", reason="step")
        incident.transition_to(IncidentState.FAILED, actor="me", reason="gave up")
        with pytest.raises(IllegalStateTransitionError):
            incident.transition_to(IncidentState.RECOVERING, actor="me", reason="retry")

    def test_negative_affected_count_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="cannot be negative"):
            _incident(affected_record_count=-1)


class TestRecoveryAttempts:
    def test_attempts_are_bounded(self) -> None:
        """Unbounded retries are forbidden by the project's quality bar."""
        incident = _incident(recovery_eligible=True)
        for _ in range(3):
            incident.begin_recovery_attempt(max_attempts=3)
        with pytest.raises(PermissionError, match="exhausted"):
            incident.begin_recovery_attempt(max_attempts=3)

    def test_ineligible_incidents_cannot_start_a_repair(self) -> None:
        incident = _incident(recovery_eligible=False)
        with pytest.raises(PermissionError, match="not eligible"):
            incident.begin_recovery_attempt(max_attempts=3)

    def test_attempt_counter_increments(self) -> None:
        incident = _incident(recovery_eligible=True)
        assert incident.begin_recovery_attempt(max_attempts=5) == 1
        assert incident.begin_recovery_attempt(max_attempts=5) == 2


class TestTriagePolicy:
    def test_money_is_never_auto_repaired(self, manager) -> None:
        """Choosing between two disagreeing totals is a human judgement."""
        result = _failed_result(
            "financial_reconciliation", FailureCategory.FINANCIAL_RECONCILIATION
        )
        incident = manager.from_result(result)
        assert incident.recovery_eligible is False
        assert incident.state is IncidentState.MANUAL_REVIEW

    def test_schema_drift_is_never_auto_repaired(self, manager) -> None:
        result = _failed_result("schema_incompatible", FailureCategory.SCHEMA_DRIFT)
        incident = manager.from_result(result)
        assert incident.recovery_eligible is False
        assert incident.state is IncidentState.MANUAL_REVIEW

    @pytest.mark.parametrize("category", sorted(NEVER_AUTO_RECOVER))
    def test_the_never_list_is_honoured_regardless_of_config(
        self, manager, config, category
    ) -> None:
        """A mis-edited YAML must not be able to authorise automatic repair."""
        incident = _incident(category=category, check_id="duplicate_business_key")
        entry = config.by_id("duplicate_business_key")
        decision = manager.decide(incident, entry)
        assert decision.recovery_eligible is False

    def test_duplicates_are_auto_recoverable(self, manager) -> None:
        result = _failed_result("duplicate_business_key", FailureCategory.DUPLICATE_EVENT)
        incident = manager.from_result(result)
        assert incident.recovery_eligible is True
        assert incident.recovery_strategy == "deduplicate"
        assert incident.state is IncidentState.RECOVERING

    def test_quarantinable_failures_pass_through_quarantined(self, manager) -> None:
        """The records really are isolated; the trail should say so."""
        result = _failed_result("missing_required_field", FailureCategory.MISSING_REQUIRED_FIELD)
        incident = manager.from_result(result)
        assert incident.state_history == ["TRIAGED", "QUARANTINED", "MANUAL_REVIEW"]

    def test_non_quarantinable_failures_skip_it(self, manager) -> None:
        result = _failed_result("duplicate_business_key", FailureCategory.DUPLICATE_EVENT)
        incident = manager.from_result(result)
        assert "QUARANTINED" not in incident.state_history

    def test_large_blast_radius_escalates_severity(self, manager) -> None:
        small = manager.from_result(
            _failed_result("duplicate_business_key", FailureCategory.DUPLICATE_EVENT, 5)
        )
        large = manager.from_result(
            CheckResult(
                check_id="duplicate_business_key",
                dataset="analytics.fact_orders",
                passed=False,
                failure_category=FailureCategory.DUPLICATE_EVENT,
                evidence=[Evidence("f", "broken", "test")],
                rows_scanned=10_000,
                rows_failed=5_000,
            )
        )
        order = [Severity.LOW, Severity.MEDIUM, Severity.HIGH, Severity.CRITICAL]
        assert order.index(large.severity) > order.index(small.severity)

    def test_triaging_twice_is_refused(self, manager) -> None:
        incident = manager.from_result(
            _failed_result("duplicate_business_key", FailureCategory.DUPLICATE_EVENT)
        )
        with pytest.raises(ValueError, match="already been triaged"):
            manager.triage(incident)

    def test_a_passing_check_raises_no_incident(self, manager) -> None:
        passing = CheckResult(
            check_id="duplicate_business_key",
            dataset="d",
            passed=True,
            failure_category=FailureCategory.DUPLICATE_EVENT,
        )
        with pytest.raises(ValueError, match="nothing to raise"):
            manager.from_result(passing)

    def test_evidence_is_carried_onto_the_incident(self, manager) -> None:
        incident = manager.from_result(
            _failed_result("duplicate_business_key", FailureCategory.DUPLICATE_EVENT)
        )
        assert incident.evidence and incident.evidence[0]["message"] == "broken"
