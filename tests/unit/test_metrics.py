"""Metric recording.

Each test uses its own registry. Sharing the default one lets values leak
between tests, which turns a failure into a puzzle about execution order.
"""

from __future__ import annotations

from uuid import uuid4

import pytest

from datatrust.enums import FailureCategory, Severity, TrustStatus
from datatrust.incidents import Incident
from datatrust.lineage import default_graph, evaluate_trust
from datatrust.metrics import (
    MetricsRegistry,
    observe_batch,
    observe_check,
    observe_recovery,
    observe_trust,
    snapshot,
)
from datatrust.quality.base import CheckResult, Evidence
from datatrust.recovery.models import RecoveryOutcome, RecoveryStrategyName
from datatrust.storage.models import BatchOutcome, BatchStatus

pytestmark = pytest.mark.unit


@pytest.fixture
def metrics() -> MetricsRegistry:
    return MetricsRegistry()


def _value(metrics: MetricsRegistry, name: str, **labels: str) -> float:
    values = snapshot(metrics)
    wanted = ",".join(f"{k}={v}" for k, v in sorted(labels.items()))
    key = f"{name}{{{wanted}}}" if wanted else name
    return values.get(key, 0.0)


class TestIsolation:
    def test_registries_do_not_share_state(self) -> None:
        first, second = MetricsRegistry(), MetricsRegistry()
        outcome = BatchOutcome(
            batch_id=uuid4(),
            consumer_group="g",
            topic="t",
            status=BatchStatus.COMMITTED,
            record_count=5,
            accepted_count=5,
        )
        observe_batch(outcome, metrics=first)
        assert _value(first, "datatrust_batches_total", topic="t", status="COMMITTED") == 1
        assert _value(second, "datatrust_batches_total", topic="t", status="COMMITTED") == 0


class TestBatchMetrics:
    def test_counts_each_outcome_separately(self, metrics: MetricsRegistry) -> None:
        """Duplicates are not a quality problem; they must not be conflated."""
        outcome = BatchOutcome(
            batch_id=uuid4(),
            consumer_group="g",
            topic="datatrust.orders",
            status=BatchStatus.COMMITTED,
            record_count=10,
            accepted_count=6,
            quarantined_count=1,
            duplicate_count=3,
            duration_ms=12,
        )
        observe_batch(outcome, metrics=metrics)

        topic = "datatrust.orders"
        assert _value(metrics, "datatrust_events_total", topic=topic, outcome="accepted") == 6
        assert _value(metrics, "datatrust_events_total", topic=topic, outcome="quarantined") == 1
        assert _value(metrics, "datatrust_events_total", topic=topic, outcome="duplicate") == 3

    def test_duplicates_are_recorded_as_prevented_effects(self, metrics: MetricsRegistry) -> None:
        outcome = BatchOutcome(
            batch_id=uuid4(),
            consumer_group="g",
            topic="t",
            status=BatchStatus.COMMITTED,
            record_count=4,
            duplicate_count=4,
        )
        observe_batch(outcome, metrics=metrics)
        assert _value(metrics, "datatrust_duplicates_prevented_total", source="ingestion") == 4

    def test_duration_is_recorded_in_seconds(self, metrics: MetricsRegistry) -> None:
        outcome = BatchOutcome(
            batch_id=uuid4(),
            consumer_group="g",
            topic="t",
            status=BatchStatus.COMMITTED,
            record_count=1,
            accepted_count=1,
            duration_ms=250,
        )
        observe_batch(outcome, metrics=metrics)
        total = snapshot(metrics).get("datatrust_batch_duration_seconds_sum{topic=t}", 0.0)
        assert total == pytest.approx(0.25)


class TestQualityMetrics:
    def test_passing_and_failing_checks_are_distinguished(self, metrics: MetricsRegistry) -> None:
        passing = CheckResult(
            check_id="freshness",
            dataset="d",
            passed=True,
            failure_category=FailureCategory.FRESHNESS_VIOLATION,
            rows_scanned=10,
        )
        failing = CheckResult(
            check_id="freshness",
            dataset="d",
            passed=False,
            failure_category=FailureCategory.FRESHNESS_VIOLATION,
            evidence=[Evidence("f", "stale", "stale")],
            rows_scanned=10,
            rows_failed=2,
        )
        observe_check(passing, metrics=metrics)
        observe_check(failing, metrics=metrics)

        assert (
            _value(
                metrics, "datatrust_quality_check_runs_total", check_id="freshness", result="passed"
            )
            == 1
        )
        assert (
            _value(
                metrics, "datatrust_quality_check_runs_total", check_id="freshness", result="failed"
            )
            == 1
        )
        assert (
            _value(
                metrics, "datatrust_quality_rows_failed_total", check_id="freshness", dataset="d"
            )
            == 2
        )


class TestRecoveryMetrics:
    def test_outcome_and_verification_are_both_recorded(self, metrics: MetricsRegistry) -> None:
        outcome = RecoveryOutcome(
            incident_id=uuid4(),
            strategy=RecoveryStrategyName.REBUILD_PARTITION,
            attempt=1,
            duplicates_prevented=7,
        )
        outcome.finish(succeeded=True)

        class _Verification:
            passed = True

        observe_recovery(outcome, verification=_Verification(), metrics=metrics)

        strategy = RecoveryStrategyName.REBUILD_PARTITION.value
        assert (
            _value(metrics, "datatrust_recovery_runs_total", strategy=strategy, outcome="succeeded")
            == 1
        )
        assert _value(metrics, "datatrust_verifications_total", result="passed") == 1
        assert _value(metrics, "datatrust_duplicates_prevented_total", source="recovery") == 7

    def test_a_failed_recovery_is_not_counted_as_success(self, metrics: MetricsRegistry) -> None:
        outcome = RecoveryOutcome(
            incident_id=uuid4(), strategy=RecoveryStrategyName.RETRY, attempt=1
        )
        outcome.finish(succeeded=False, error=RuntimeError("nope"))
        observe_recovery(outcome, metrics=metrics)

        strategy = RecoveryStrategyName.RETRY.value
        assert (
            _value(metrics, "datatrust_recovery_runs_total", strategy=strategy, outcome="failed")
            == 1
        )
        assert (
            _value(metrics, "datatrust_recovery_runs_total", strategy=strategy, outcome="succeeded")
            == 0
        )


class TestTrustMetrics:
    def test_trust_counts_come_from_the_lineage_graph(self, metrics: MetricsRegistry) -> None:
        graph = default_graph()
        incident = Incident(
            failure_category=FailureCategory.DOWNSTREAM_CORRUPTION,
            dataset="analytics.fact_orders",
            severity=Severity.CRITICAL,
        )
        trust = evaluate_trust(graph, [incident])
        observe_trust(trust, metrics=metrics)

        assert (
            _value(
                metrics, "datatrust_datasets_by_trust_status", status=TrustStatus.UNTRUSTED.value
            )
            == 1
        )
        assert (
            _value(metrics, "datatrust_datasets_by_trust_status", status=TrustStatus.DEGRADED.value)
            == 3
        )


class TestExposition:
    def test_output_is_prometheus_text_format(self, metrics: MetricsRegistry) -> None:
        outcome = BatchOutcome(
            batch_id=uuid4(),
            consumer_group="g",
            topic="t",
            status=BatchStatus.COMMITTED,
            record_count=1,
            accepted_count=1,
        )
        observe_batch(outcome, metrics=metrics)
        text = metrics.expose().decode()
        assert "# HELP datatrust_batches_total" in text
        assert "# TYPE datatrust_batches_total counter" in text

    def test_every_metric_is_namespaced(self, metrics: MetricsRegistry) -> None:
        """Un-namespaced metrics collide with everything else on the scrape."""
        for metric in metrics.registry.collect():
            assert metric.name.startswith("datatrust_"), metric.name
