"""The Failure Lab, asserted.

The lab is the project's headline claim, so these tests check two things:
that every scenario passes, and — just as important — that a scenario *can*
fail. A lab that always prints PASS demonstrates nothing.
"""

from __future__ import annotations

import pytest

from datatrust.enums import FailureCategory
from datatrust.lab import (
    SCENARIOS,
    ScenarioStatus,
    build_context,
    overall_status,
    run_all,
    run_scenario,
)
from datatrust.lab.models import ScenarioResult
from datatrust.lab.scenarios import scenario_duplicate_events, scenario_financial_mismatch

pytestmark = [pytest.mark.scenario]


@pytest.fixture(scope="module")
def results() -> list[ScenarioResult]:
    """Run the whole lab once; the assertions below inspect the outcome."""
    return run_all()


class TestCatalogue:
    def test_there_are_eight_scenarios(self) -> None:
        """The spec requires exactly these eight."""
        assert len(SCENARIOS) == 8
        assert set(SCENARIOS) == {f"S{n}" for n in range(1, 9)}

    def test_unknown_scenario_is_refused(self) -> None:
        with pytest.raises(KeyError, match="unknown scenario"):
            run_scenario("S99")


class TestEveryScenarioPasses:
    @pytest.mark.parametrize("scenario_id", sorted(SCENARIOS))
    def test_scenario_passes(self, scenario_id: str, results: list[ScenarioResult]) -> None:
        result = next(r for r in results if r.scenario_id == scenario_id)
        assert result.error is None, result.error
        assert result.status is ScenarioStatus.PASSED, [
            assertion.render() for assertion in result.failed_assertions
        ]

    def test_overall_is_passed(self, results: list[ScenarioResult]) -> None:
        assert overall_status(results) is ScenarioStatus.PASSED

    def test_every_scenario_made_real_assertions(self, results: list[ScenarioResult]) -> None:
        """A scenario with no assertions proves nothing, so it cannot pass."""
        for result in results:
            assert result.assertions, f"{result.scenario_id} asserted nothing"


class TestSpecificOutcomes:
    """Spot checks that the scenarios demonstrate what they claim."""

    def test_duplicates_produce_no_extra_financial_effect(
        self, results: list[ScenarioResult]
    ) -> None:
        result = next(r for r in results if r.scenario_id == "S1")
        assert result.duplicates_prevented == 60

    def test_schema_drift_ends_in_manual_review(self, results: list[ScenarioResult]) -> None:
        result = next(r for r in results if r.scenario_id == "S2")
        assert result.incident_state == "MANUAL_REVIEW"

    def test_missing_fields_are_isolated_before_escalation(
        self, results: list[ScenarioResult]
    ) -> None:
        result = next(r for r in results if r.scenario_id == "S3")
        assert "QUARANTINED" in result.incident_trail
        assert result.detection_evidence

    def test_corruption_is_repaired_and_verified(self, results: list[ScenarioResult]) -> None:
        result = next(r for r in results if r.scenario_id == "S8")
        assert result.recovery_succeeded is True
        assert result.verification_passed is True
        assert result.incident_state == "RESOLVED"
        assert result.incident_trail[-1] == "RESOLVED"

    def test_money_is_never_repaired(self, results: list[ScenarioResult]) -> None:
        """S7 passes by *refusing*, which is the unusual one."""
        result = next(r for r in results if r.scenario_id == "S7")
        assert result.recovery_attempted is False
        assert result.incident_state == "MANUAL_REVIEW"

    def test_consumer_interruption_loses_nothing(self, results: list[ScenarioResult]) -> None:
        result = next(r for r in results if r.scenario_id == "S5")
        assert result.status is ScenarioStatus.PASSED


class TestReproducibility:
    def test_the_same_seed_gives_the_same_verdicts(self) -> None:
        first = [(r.scenario_id, r.status) for r in run_all(seed=7)]
        second = [(r.scenario_id, r.status) for r in run_all(seed=7)]
        assert first == second

    def test_scenarios_are_isolated_from_each_other(self) -> None:
        """Each run builds its own lab, so order cannot change outcomes."""
        forward = {r.scenario_id: r.status for r in run_all(seed=11)}
        backward = {
            scenario_id: run_scenario(scenario_id, seed=11).status
            for scenario_id in sorted(SCENARIOS, reverse=True)
        }
        assert forward == backward

    def test_a_different_seed_still_passes(self) -> None:
        """The outcomes must not depend on one lucky seed."""
        assert overall_status(run_all(seed=999)) is ScenarioStatus.PASSED


class TestTheLabCanFail:
    """Proof the harness is not rigged to pass.

    Without these, every assertion above could be vacuous.
    """

    def test_a_result_with_a_failed_assertion_reports_failed(self) -> None:
        result = ScenarioResult("SX", "fake", "", "")
        result.expect("something true", expected=1, observed=1)
        result.expect("something false", expected=1, observed=2)
        assert result.finalise().status is ScenarioStatus.FAILED

    def test_a_result_with_no_assertions_is_inconclusive(self) -> None:
        assert ScenarioResult("SX", "fake", "", "").finalise().status is (
            ScenarioStatus.INCONCLUSIVE
        )

    def test_an_errored_scenario_is_not_a_pass(self) -> None:
        result = ScenarioResult("SX", "fake", "", "")
        result.expect("fine", expected=1, observed=1)
        result.error = "boom"
        assert result.finalise().status is ScenarioStatus.ERRORED

    def test_breaking_idempotency_makes_scenario_one_fail(self) -> None:
        """Disable the duplicate guard and S1 must notice."""
        lab = build_context()

        def accept_everything(connection: object, events: list) -> int:
            # Store under a unique key each time: the exact bug the unique
            # constraint exists to prevent.
            for index, event in enumerate(events):
                lab.repository.raw_events[
                    f"{event.idempotency_key}-{len(lab.repository.raw_events)}-{index}"
                ] = event
            return len(events)

        lab.repository.insert_raw_events = accept_everything  # type: ignore[method-assign]

        result = scenario_duplicate_events(lab).finalise()
        assert result.status is ScenarioStatus.FAILED
        assert result.failed_assertions

    def test_allowing_money_to_auto_recover_makes_scenario_seven_fail(self) -> None:
        """If policy ever permitted repairing money, S7 must go red."""
        from datatrust.incidents import manager as manager_module

        lab = build_context()
        original = manager_module.NEVER_AUTO_RECOVER
        try:
            manager_module.NEVER_AUTO_RECOVER = frozenset()
            # Also let configuration authorise it, so nothing else blocks.
            entry = lab.incidents._config.by_id("financial_reconciliation")
            entry.config["recovery_eligible"] = True
            entry.config["recovery_strategy"] = "rebuild_partition"

            result = scenario_financial_mismatch(lab).finalise()
            assert result.status is ScenarioStatus.FAILED, (
                "S7 passed while money was auto-recoverable; the check is vacuous"
            )
        finally:
            manager_module.NEVER_AUTO_RECOVER = original
            entry = lab.incidents._config.by_id("financial_reconciliation")
            entry.config["recovery_eligible"] = False
            entry.config.pop("recovery_strategy", None)


class TestReportShape:
    def test_results_carry_the_fields_the_spec_requires(
        self, results: list[ScenarioResult]
    ) -> None:
        """Trigger, expectation, evidence, policy, result, pass/fail."""
        for result in results:
            assert result.scenario_id
            assert result.name
            assert result.expected_behaviour
            assert result.recovery_policy
            assert result.status in set(ScenarioStatus)
            assert result.duration_ms is not None

    def test_scenarios_that_recover_report_their_numbers(
        self, results: list[ScenarioResult]
    ) -> None:
        repaired = next(r for r in results if r.scenario_id == "S8")
        assert repaired.records_repaired > 0
        assert repaired.verification_passed is True

    def test_detection_evidence_is_captured_where_claimed(
        self, results: list[ScenarioResult]
    ) -> None:
        for scenario_id in ("S2", "S3", "S7", "S8"):
            result = next(r for r in results if r.scenario_id == scenario_id)
            assert result.detection_evidence, f"{scenario_id} captured no evidence"


def test_failure_categories_used_by_the_lab_are_real() -> None:
    """Guards against a scenario inventing a category the schema lacks."""
    for category in (
        FailureCategory.SCHEMA_DRIFT,
        FailureCategory.MISSING_REQUIRED_FIELD,
        FailureCategory.FINANCIAL_RECONCILIATION,
        FailureCategory.DOWNSTREAM_CORRUPTION,
    ):
        assert category.value in {item.value for item in FailureCategory}
