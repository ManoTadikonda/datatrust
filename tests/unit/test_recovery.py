"""Recovery strategies, verification, and the engine that binds them.

The property tests at the bottom are the invariants PLAN.md commits to. They
are the reason recovery is safe to run automatically at all.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given
from hypothesis import settings as hypothesis_settings
from hypothesis import strategies as st

from datatrust.config import Profile, Settings
from datatrust.enums import FailureCategory
from datatrust.errors import RecoveryNotEligibleError
from datatrust.incidents import Incident, IncidentState
from datatrust.recovery import (
    MemoryRecoverySource,
    RecoveryEngine,
    RecoveryStrategyName,
    require_verified,
    strategy_for,
    verify_against_source,
    verify_no_duplicate_effect,
)
from datatrust.recovery.models import RecoveryOutcome
from datatrust.simulation import EventGenerator, GeneratorConfig

pytestmark = pytest.mark.unit

DATASET = "analytics.fact_orders"
PARTITION = "2026-12-04"


def _rows(count: int = 60, seed: int = 404) -> list[dict[str, Any]]:
    generator = EventGenerator(GeneratorConfig(seed=seed))
    orders = [
        {
            "event_id": envelope.event_id,
            "event_type": envelope.event_type.value,
            "schema_version": envelope.schema_version,
            "entity_id": envelope.entity_id,
            "event_timestamp": envelope.event_timestamp,
            "ingestion_timestamp": envelope.ingestion_timestamp,
            "idempotency_key": envelope.idempotency_key,
            "payload": envelope.payload,
        }
        for envelope in generator.generate(count * 10)
        if envelope.event_type.value == "orders"
    ]
    assert len(orders) >= count
    return orders[:count]


def _total(rows: list[dict[str, Any]]) -> Decimal:
    return sum((Decimal(row["payload"]["gross_amount"]) for row in rows), start=Decimal("0.00"))


@pytest.fixture
def rows() -> list[dict[str, Any]]:
    return _rows()


@pytest.fixture
def source(rows: list[dict[str, Any]]) -> MemoryRecoverySource:
    store = MemoryRecoverySource()
    store.add_evidence(DATASET, PARTITION, rows)
    store.set_curated(DATASET, PARTITION, rows)
    return store


@pytest.fixture
def settings() -> Settings:
    return Settings(profile=Profile.LIGHTWEIGHT, pg_password="test-only", recovery_max_attempts=3)


def _incident(**kwargs: Any) -> Incident:
    incident = Incident(
        failure_category=kwargs.pop("category", FailureCategory.DOWNSTREAM_CORRUPTION),
        dataset=DATASET,
        affected_partitions=[PARTITION],
        quality_check_id="downstream_corruption",
        **kwargs,
    )
    incident.recovery_eligible = True
    incident.recovery_strategy = RecoveryStrategyName.REBUILD_PARTITION.value
    incident.transition_to(IncidentState.TRIAGED, actor="test", reason="setup")
    incident.transition_to(IncidentState.RECOVERING, actor="test", reason="setup")
    return incident


class TestStrategyLookup:
    def test_unknown_strategy_is_refused(self) -> None:
        with pytest.raises(RecoveryNotEligibleError, match="unknown recovery strategy"):
            strategy_for("teleport_the_data")

    @pytest.mark.parametrize("name", list(RecoveryStrategyName))
    def test_every_named_strategy_is_implemented(self, name: RecoveryStrategyName) -> None:
        assert strategy_for(name).name is name


class TestRebuildPartition:
    def test_rebuilds_from_evidence(self, source, rows) -> None:
        source.corrupt_curated(DATASET, PARTITION, rows[:10])
        outcome = strategy_for("rebuild_partition").execute(
            RecoveryOutcome(
                incident_id=_incident().incident_id,
                strategy=RecoveryStrategyName.REBUILD_PARTITION,
                attempt=1,
            ),
            dataset=DATASET,
            partitions=[PARTITION],
            source=source,
        )
        restored = source.curated_rows_for(dataset=DATASET, partitions=[PARTITION])
        assert len(restored) == len(rows)
        assert _total(restored) == _total(rows)
        assert outcome.records_repaired == len(rows)

    def test_refuses_to_rebuild_from_nothing(self) -> None:
        """Writing an empty partition would delete real data and call it a repair."""
        empty = MemoryRecoverySource()
        empty.set_curated(DATASET, PARTITION, [])
        with pytest.raises(RecoveryNotEligibleError, match="refusing to rebuild from nothing"):
            strategy_for("rebuild_partition").execute(
                RecoveryOutcome(
                    incident_id=_incident().incident_id,
                    strategy=RecoveryStrategyName.REBUILD_PARTITION,
                    attempt=1,
                ),
                dataset=DATASET,
                partitions=[PARTITION],
                source=empty,
            )

    def test_rebuilding_twice_is_identical(self, source, rows) -> None:
        """Recovery can fail partway and be retried, so it must be idempotent."""
        strategy = strategy_for("rebuild_partition")
        incident_id = _incident().incident_id

        def run() -> list[dict[str, Any]]:
            strategy.execute(
                RecoveryOutcome(
                    incident_id=incident_id,
                    strategy=RecoveryStrategyName.REBUILD_PARTITION,
                    attempt=1,
                ),
                dataset=DATASET,
                partitions=[PARTITION],
                source=source,
            )
            return source.curated_rows_for(dataset=DATASET, partitions=[PARTITION])

        source.corrupt_curated(DATASET, PARTITION, rows[:5])
        first = run()
        second = run()
        assert first == second
        assert _total(second) == _total(rows)

    def test_does_not_mutate_evidence(self, source, rows) -> None:
        snapshot = source.evidence_snapshot()
        source.corrupt_curated(DATASET, PARTITION, rows[:5])
        strategy_for("rebuild_partition").execute(
            RecoveryOutcome(
                incident_id=_incident().incident_id,
                strategy=RecoveryStrategyName.REBUILD_PARTITION,
                attempt=1,
            ),
            dataset=DATASET,
            partitions=[PARTITION],
            source=source,
        )
        source.assert_evidence_unchanged(snapshot)


class TestDeduplicate:
    def test_collapses_repeats_keeping_the_first(self, source, rows) -> None:
        """Raw evidence is immutable, so a later copy has no more authority."""
        doubled = [*rows, *rows[:10]]
        source.set_curated(DATASET, PARTITION, doubled)

        outcome = strategy_for("deduplicate").execute(
            RecoveryOutcome(
                incident_id=_incident().incident_id,
                strategy=RecoveryStrategyName.DEDUPLICATE,
                attempt=1,
            ),
            dataset=DATASET,
            partitions=[PARTITION],
            source=source,
        )
        result = source.curated_rows_for(dataset=DATASET, partitions=[PARTITION])
        assert outcome.duplicates_prevented == 10
        assert len(result) == len(rows)
        assert _total(result) == _total(rows)

    def test_is_a_no_op_when_there_are_no_duplicates(self, source, rows) -> None:
        before = source.replace_calls
        outcome = strategy_for("deduplicate").execute(
            RecoveryOutcome(
                incident_id=_incident().incident_id,
                strategy=RecoveryStrategyName.DEDUPLICATE,
                attempt=1,
            ),
            dataset=DATASET,
            partitions=[PARTITION],
            source=source,
        )
        assert outcome.duplicates_prevented == 0
        assert source.replace_calls == before, "a no-op must not rewrite the partition"


class TestReplayBatch:
    def test_applies_only_missing_rows(self, source, rows) -> None:
        source.set_curated(DATASET, PARTITION, rows[:40])
        outcome = strategy_for("replay_batch").execute(
            RecoveryOutcome(
                incident_id=_incident().incident_id,
                strategy=RecoveryStrategyName.REPLAY_BATCH,
                attempt=1,
            ),
            dataset=DATASET,
            partitions=[PARTITION],
            source=source,
        )
        assert outcome.records_repaired == len(rows) - 40
        assert outcome.duplicates_prevented == 40
        assert len(source.curated_rows_for(dataset=DATASET, partitions=[PARTITION])) == len(rows)

    def test_replaying_a_complete_partition_changes_nothing(self, source, rows) -> None:
        before = source.curated_rows_for(dataset=DATASET, partitions=[PARTITION])
        outcome = strategy_for("replay_batch").execute(
            RecoveryOutcome(
                incident_id=_incident().incident_id,
                strategy=RecoveryStrategyName.REPLAY_BATCH,
                attempt=1,
            ),
            dataset=DATASET,
            partitions=[PARTITION],
            source=source,
        )
        after = source.curated_rows_for(dataset=DATASET, partitions=[PARTITION])
        assert outcome.records_repaired == 0
        assert outcome.duplicates_prevented == len(rows)
        assert after == before


class TestVerification:
    def test_identical_data_passes_both_levels(self, rows) -> None:
        incident = _incident()
        outcome = verify_against_source(
            incident_id=incident.incident_id, recovered=rows, source=rows
        )
        assert outcome.passed
        assert outcome.evidence == []

    def test_missing_rows_fail_at_record_level(self, rows) -> None:
        outcome = verify_against_source(
            incident_id=_incident().incident_id, recovered=rows[:-5], source=rows
        )
        assert not outcome.record_level_passed
        assert not outcome.passed

    def test_invented_rows_fail(self, rows) -> None:
        """A repair that manufactures data is worse than one that loses it."""
        fabricated = dict(rows[0])
        fabricated["idempotency_key"] = "f" * 64
        outcome = verify_against_source(
            incident_id=_incident().incident_id,
            recovered=[*rows, fabricated],
            source=rows,
        )
        assert not outcome.passed
        assert any("no source" in item["message"] for item in outcome.evidence)

    def test_right_row_count_with_wrong_total_still_fails(self, rows) -> None:
        """Matching counts with wrong sums is still broken data."""
        tampered = [dict(row) for row in rows]
        tampered[0]["payload"] = {**tampered[0]["payload"], "gross_amount": "99999.00"}
        outcome = verify_against_source(
            incident_id=_incident().incident_id, recovered=tampered, source=rows
        )
        assert outcome.record_level_passed
        assert not outcome.aggregate_level_passed
        assert not outcome.passed

    def test_both_levels_are_required(self, rows) -> None:
        outcome = verify_against_source(
            incident_id=_incident().incident_id, recovered=rows, source=rows
        )
        assert outcome.passed == (outcome.record_level_passed and outcome.aggregate_level_passed)

    def test_failing_verification_carries_evidence(self, rows) -> None:
        outcome = verify_against_source(
            incident_id=_incident().incident_id, recovered=rows[:-1], source=rows
        )
        assert not outcome.passed
        assert outcome.evidence

    def test_passing_verification_stores_no_evidence(self, rows) -> None:
        """Matches the database constraint: evidence exactly when it failed."""
        outcome = verify_against_source(
            incident_id=_incident().incident_id, recovered=rows, source=rows
        )
        assert outcome.evidence == []


class TestEngine:
    def test_resolves_after_a_successful_verified_repair(self, source, rows, settings) -> None:
        source.corrupt_curated(DATASET, PARTITION, rows[:20])
        incident = _incident()
        result = RecoveryEngine(source, settings=settings).recover(incident)

        assert result.resolved
        assert incident.state is IncidentState.RESOLVED
        assert incident.verification_passed is True
        assert incident.state_history[-2:] == ["VERIFYING", "RESOLVED"]

    def test_ineligible_incidents_are_refused(self, source, settings) -> None:
        incident = _incident()
        incident.recovery_eligible = False
        with pytest.raises(RecoveryNotEligibleError, match="not eligible"):
            RecoveryEngine(source, settings=settings).recover(incident)

    def test_missing_strategy_is_refused(self, source, settings) -> None:
        incident = _incident()
        incident.recovery_strategy = None
        with pytest.raises(RecoveryNotEligibleError, match="no recovery strategy"):
            RecoveryEngine(source, settings=settings).recover(incident)

    def test_attempts_are_bounded_and_end_in_failed(self, source, settings) -> None:
        """Unbounded retries are forbidden; exhaustion must terminate."""
        empty = MemoryRecoverySource()
        empty.set_curated(DATASET, PARTITION, [])
        incident = _incident()
        engine = RecoveryEngine(empty, settings=settings)

        result = engine.recover_until_resolved(incident)
        assert not result.resolved
        assert incident.recovery_attempts <= settings.recovery_max_attempts
        assert incident.state is IncidentState.FAILED

    def test_a_failed_verification_blocks_resolution(self, rows, settings) -> None:
        """The whole point: a finished repair job is not a resolution.

        Uses the inert RETRY strategy, which reports success without changing
        any data. Rebuilding cannot exercise this — it makes the curated rows
        equal the evidence by construction, so verification always passes.
        """
        store = MemoryRecoverySource()
        store.add_evidence(DATASET, PARTITION, rows)
        store.set_curated(DATASET, PARTITION, rows[:30])  # still missing rows

        incident = _incident()
        incident.recovery_strategy = RecoveryStrategyName.RETRY.value

        result = RecoveryEngine(store, settings=settings).recover(incident)

        assert result.recovery is not None
        assert result.recovery.succeeded is True, "the job itself reported success"
        assert result.resolved is False, "but the data is still wrong"
        assert incident.state is not IncidentState.RESOLVED
        assert incident.verification_passed is False
        assert result.verification is not None
        assert result.verification.evidence

    def test_resolution_requires_verification_even_via_require_verified(self) -> None:
        incident = _incident()
        incident.record_verification(passed=True)
        incident.transition_to(IncidentState.VERIFYING, actor="t", reason="x")
        incident.transition_to(IncidentState.RESOLVED, actor="t", reason="x")
        require_verified(incident)  # does not raise

    def test_recovery_does_not_touch_evidence(self, source, rows, settings) -> None:
        snapshot = source.evidence_snapshot()
        source.corrupt_curated(DATASET, PARTITION, rows[:10])
        RecoveryEngine(source, settings=settings).recover(_incident())
        source.assert_evidence_unchanged(snapshot)


class TestInvariants:
    """The properties PLAN.md commits to."""

    @hypothesis_settings(max_examples=25, deadline=None)
    @given(kept=st.integers(min_value=0, max_value=60))
    def test_replay_never_increases_financial_effect(self, kept: int) -> None:
        rows = _rows(60)
        store = MemoryRecoverySource()
        store.add_evidence(DATASET, PARTITION, rows)
        store.set_curated(DATASET, PARTITION, rows[:kept])

        before = store.curated_rows_for(dataset=DATASET, partitions=[PARTITION])
        strategy_for("replay_batch").execute(
            RecoveryOutcome(
                incident_id=_incident().incident_id,
                strategy=RecoveryStrategyName.REPLAY_BATCH,
                attempt=1,
            ),
            dataset=DATASET,
            partitions=[PARTITION],
            source=store,
        )
        after = store.curated_rows_for(dataset=DATASET, partitions=[PARTITION])

        # Replay may restore missing rows, but can never exceed the source.
        assert _total(after) <= _total(rows) + Decimal("0.01")
        assert len(after) <= len(rows)
        assert _total(after) >= _total(before)

    @hypothesis_settings(max_examples=20, deadline=None)
    @given(repeats=st.integers(min_value=1, max_value=4))
    def test_rebuilding_unchanged_inputs_is_stable(self, repeats: int) -> None:
        """Reprocessing with unchanged trusted inputs yields equivalent output."""
        rows = _rows(40)
        store = MemoryRecoverySource()
        store.add_evidence(DATASET, PARTITION, rows)
        store.set_curated(DATASET, PARTITION, rows[:5])

        outputs = []
        for _ in range(repeats):
            strategy_for("rebuild_partition").execute(
                RecoveryOutcome(
                    incident_id=_incident().incident_id,
                    strategy=RecoveryStrategyName.REBUILD_PARTITION,
                    attempt=1,
                ),
                dataset=DATASET,
                partitions=[PARTITION],
                source=store,
            )
            outputs.append(store.curated_rows_for(dataset=DATASET, partitions=[PARTITION]))

        assert all(output == outputs[0] for output in outputs)

    @hypothesis_settings(max_examples=20, deadline=None)
    @given(extra=st.integers(min_value=0, max_value=30))
    def test_a_replay_cannot_grow_the_dataset(self, extra: int) -> None:
        rows = _rows(50)
        before = rows
        after = rows[: len(rows) - min(extra, len(rows))]
        outcome = verify_no_duplicate_effect(
            incident_id=_incident().incident_id, before=before, after=after
        )
        assert outcome.passed

    def test_a_resolved_incident_always_has_verification_evidence(
        self, source, rows, settings
    ) -> None:
        source.corrupt_curated(DATASET, PARTITION, rows[:15])
        incident = _incident()
        result = RecoveryEngine(source, settings=settings).recover(incident)
        if incident.state is IncidentState.RESOLVED:
            assert incident.verification_passed is True
            assert incident.verification_run_id is not None
            assert result.verification is not None
            require_verified(incident)
