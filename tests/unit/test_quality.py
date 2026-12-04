"""Quality check behaviour, configuration validation, and engine wiring.

Two properties matter beyond "does it detect the bad thing":

* No false positives on valid data. A check that fires constantly gets muted,
  and a muted check detects nothing.
* Every failure carries actionable evidence, which both the dataclass and the
  database enforce.
"""

from __future__ import annotations

import copy
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

from datatrust.enums import FailureCategory, Severity
from datatrust.quality import CheckContext, CheckResult, Evidence, QualityEngine
from datatrust.quality.checks import (
    CHECK_CLASSES,
    MAX_EVIDENCE_ROWS,
    DownstreamCorruptionCheck,
    DuplicateBusinessKeyCheck,
    FinancialReconciliationCheck,
    FreshnessCheck,
    LateArrivalCheck,
    MissingRequiredFieldCheck,
    NumericRangeCheck,
    ReferentialIntegrityCheck,
    SchemaCompatibilityCheck,
    VolumeAnomalyCheck,
    build_registry,
)
from datatrust.quality.config import ConfigError, load_config, parse_config
from datatrust.simulation import EventGenerator, GeneratorConfig

pytestmark = pytest.mark.unit

NOW = datetime(2026, 12, 4, 12, 0, tzinfo=UTC)


def _rows(count: int = 300, seed: int = 5) -> list[dict[str, Any]]:
    generator = EventGenerator(GeneratorConfig(seed=seed))
    return [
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
        for envelope in generator.generate(count)
    ]


def _ctx(rows: list[dict[str, Any]], **kwargs: Any) -> CheckContext:
    reference = kwargs.pop("reference", {})
    reference.setdefault("now", max(row["ingestion_timestamp"] for row in rows))
    return CheckContext(dataset="analytics.fact_orders", rows=rows, reference=reference, **kwargs)


class TestCheckResultInvariants:
    def test_failure_without_evidence_is_rejected(self) -> None:
        """Mirrors the database CHECK: a failure nobody can act on is useless."""
        with pytest.raises(ValueError, match="failed without evidence"):
            CheckResult(
                check_id="x",
                dataset="d",
                passed=False,
                failure_category=FailureCategory.NULL_VIOLATION,
            )

    def test_failed_rows_cannot_exceed_scanned(self) -> None:
        with pytest.raises(ValueError, match="exceeds rows_scanned"):
            CheckResult(
                check_id="x",
                dataset="d",
                passed=True,
                failure_category=FailureCategory.NULL_VIOLATION,
                rows_scanned=5,
                rows_failed=6,
            )

    def test_passing_check_cannot_report_failed_rows(self) -> None:
        with pytest.raises(ValueError, match="passed but reported"):
            CheckResult(
                check_id="x",
                dataset="d",
                passed=True,
                failure_category=FailureCategory.NULL_VIOLATION,
                rows_scanned=5,
                rows_failed=2,
            )

    def test_evidence_is_truncated(self) -> None:
        evidence = Evidence("f", "m", "t", observed="x" * 5000)
        assert len(str(evidence.as_dict()["observed"])) <= 200


class TestNoFalsePositives:
    """Generated data is valid by construction; nothing should fire on it."""

    def test_every_check_passes_on_valid_data(self) -> None:
        engine = QualityEngine()
        report = engine.evaluate(_ctx(_rows(400)))
        assert report.passed, [result.check_id for result in report.failures]

    def test_all_eleven_checks_actually_run(self) -> None:
        engine = QualityEngine()
        report = engine.evaluate(_ctx(_rows(100)))
        assert len(report.results) == len(CHECK_CLASSES)


class TestMissingRequiredField:
    def test_detects_a_removed_field(self) -> None:
        rows = _rows(50)
        order = next(row for row in rows if row["event_type"] == "orders")
        del order["payload"]["customer_id"]

        result = MissingRequiredFieldCheck().run(_ctx(rows))
        assert not result.passed
        assert result.rows_failed == 1
        assert result.evidence[0].field_path == "customer_id"

    def test_empty_string_counts_as_missing(self) -> None:
        rows = _rows(50)
        order = next(row for row in rows if row["event_type"] == "orders")
        order["payload"]["customer_id"] = ""
        assert not MissingRequiredFieldCheck().run(_ctx(rows)).passed


class TestDuplicateBusinessKey:
    def test_tolerates_duplicates_below_the_threshold(self) -> None:
        """At-least-once delivery makes some replay normal, not an incident."""
        rows = _rows(300)
        rows.append(copy.deepcopy(rows[0]))
        result = DuplicateBusinessKeyCheck().run(_ctx(rows, config={"rate_threshold": 0.02}))
        assert result.passed

    def test_flags_duplicates_above_the_threshold(self) -> None:
        rows = _rows(100)
        rows.extend(copy.deepcopy(rows[:40]))
        result = DuplicateBusinessKeyCheck().run(_ctx(rows, config={"rate_threshold": 0.02}))
        assert not result.passed
        assert result.rows_failed == 40

    def test_threshold_is_configurable(self) -> None:
        rows = _rows(100)
        rows.extend(copy.deepcopy(rows[:40]))
        relaxed = DuplicateBusinessKeyCheck().run(_ctx(rows, config={"rate_threshold": 0.9}))
        assert relaxed.passed


class TestNumericRange:
    def test_flags_an_implausible_amount(self) -> None:
        rows = _rows(50)
        order = next(row for row in rows if row["event_type"] == "orders")
        order["payload"]["gross_amount"] = "9999999.00"
        result = NumericRangeCheck().run(_ctx(rows, config={"max_order_amount": "100000.00"}))
        assert not result.passed
        assert result.evidence[0].error_type == "out_of_range"

    def test_thresholds_use_decimal_not_float(self) -> None:
        """Float thresholds reintroduce the rounding error checks exist to catch."""
        context = CheckContext(dataset="d", rows=[], config={"max_order_amount": "0.1"})
        assert context.decimal_setting("max_order_amount", "1.00") == Decimal("0.1")


class TestSchemaCompatibility:
    def test_flags_an_unregistered_version(self) -> None:
        rows = _rows(20)
        rows[0]["schema_version"] = 99
        result = SchemaCompatibilityCheck().run(_ctx(rows))
        assert not result.passed
        assert result.failure_category is FailureCategory.SCHEMA_DRIFT

    def test_flags_an_unknown_event_type(self) -> None:
        rows = _rows(20)
        rows[0]["event_type"] = "sparkles"
        result = SchemaCompatibilityCheck().run(_ctx(rows))
        assert not result.passed

    def test_accepts_both_registered_order_versions(self) -> None:
        rows = [row for row in _rows(400) if row["event_type"] == "orders"]
        assert {row["schema_version"] for row in rows} == {1, 2}
        assert SchemaCompatibilityCheck().run(_ctx(rows)).passed


class TestReferentialIntegrity:
    def test_grace_period_tolerates_an_early_payment(self) -> None:
        """Under partitioned delivery a payment can precede its order."""
        rows = [row for row in _rows(300) if row["event_type"] == "payments"][:1]
        rows[0]["event_timestamp"] = NOW - timedelta(minutes=1)
        result = ReferentialIntegrityCheck().run(
            _ctx(
                rows,
                config={"grace_period_minutes": 10},
                reference={"now": NOW, "order_ids": set()},
            )
        )
        assert result.passed

    def test_flags_a_dangling_reference_after_the_grace_period(self) -> None:
        rows = [row for row in _rows(300) if row["event_type"] == "payments"][:1]
        rows[0]["event_timestamp"] = NOW - timedelta(hours=5)
        result = ReferentialIntegrityCheck().run(
            _ctx(
                rows,
                config={"grace_period_minutes": 10},
                reference={"now": NOW, "order_ids": set()},
            )
        )
        assert not result.passed
        assert result.evidence[0].error_type == "dangling_reference"

    def test_known_parents_pass(self) -> None:
        rows = [row for row in _rows(300) if row["event_type"] == "payments"][:1]
        rows[0]["event_timestamp"] = NOW - timedelta(hours=5)
        known = {rows[0]["payload"]["order_id"]}
        result = ReferentialIntegrityCheck().run(
            _ctx(
                rows,
                config={"grace_period_minutes": 10},
                reference={"now": NOW, "order_ids": known},
            )
        )
        assert result.passed


class TestFreshness:
    def test_fresh_data_passes(self) -> None:
        rows = _rows(20)
        latest = max(row["ingestion_timestamp"] for row in rows)
        result = FreshnessCheck().run(
            _ctx(rows, config={"sla_minutes": 15}, reference={"now": latest})
        )
        assert result.passed

    def test_stale_data_fails(self) -> None:
        rows = _rows(20)
        latest = max(row["ingestion_timestamp"] for row in rows)
        result = FreshnessCheck().run(
            _ctx(rows, config={"sla_minutes": 15}, reference={"now": latest + timedelta(hours=3)})
        )
        assert not result.passed
        assert result.evidence[0].error_type == "stale"

    def test_no_rows_is_reported_not_silently_passed(self) -> None:
        """An empty dataset is a freshness problem, not a clean bill of health."""
        result = FreshnessCheck().run(
            CheckContext(dataset="d", rows=[], config={"sla_minutes": 15})
        )
        assert not result.passed
        assert result.evidence[0].error_type == "no_data"


class TestVolumeAnomaly:
    def test_needs_a_minimum_sample(self) -> None:
        """A band from three observations flags noise, not anomalies."""
        result = VolumeAnomalyCheck().run(
            _ctx(_rows(10), config={"min_sample": 50}, reference={"trailing_counts": [1, 2]})
        )
        assert result.passed

    def test_flags_a_spike(self) -> None:
        rows = _rows(300)
        result = VolumeAnomalyCheck().run(
            _ctx(
                rows,
                config={"sigma": 3.0, "min_sample": 10},
                reference={"trailing_counts": [20, 21, 19, 20, 22]},
            )
        )
        assert not result.passed
        assert result.evidence[0].error_type == "volume_anomaly"

    def test_zero_variance_history_does_not_divide_by_zero(self) -> None:
        result = VolumeAnomalyCheck().run(
            _ctx(_rows(20), config={"min_sample": 10}, reference={"trailing_counts": [20, 20, 20]})
        )
        assert result.passed


class TestLateArrival:
    def test_flags_an_event_beyond_the_watermark(self) -> None:
        rows = _rows(20)
        rows[0]["event_timestamp"] = rows[0]["ingestion_timestamp"] - timedelta(days=3)
        result = LateArrivalCheck().run(_ctx(rows, config={"watermark_minutes": 60}))
        assert not result.passed

    def test_says_when_a_rebuild_is_required(self) -> None:
        rows = _rows(20)
        rows[0]["event_timestamp"] = rows[0]["ingestion_timestamp"] - timedelta(days=3)
        result = LateArrivalCheck().run(
            _ctx(rows, config={"watermark_minutes": 60, "rebuild_threshold_minutes": 1440})
        )
        assert "must be rebuilt" in result.evidence[0].message


class TestFinancialReconciliation:
    def test_matching_totals_pass(self) -> None:
        assert FinancialReconciliationCheck().run(_ctx(_rows(400))).passed

    def test_payment_disagreeing_with_its_order_fails(self) -> None:
        rows = _rows(400)
        payment = next(row for row in rows if row["event_type"] == "payments")
        order_id = payment["payload"]["order_id"]
        payment["payload"]["amount"] = "1.00"
        for row in rows:
            if row["event_type"] == "orders" and row["payload"].get("order_id") == order_id:
                row["payload"]["gross_amount"] = "500.00"

        result = FinancialReconciliationCheck().run(_ctx(rows, config={"tolerance": "0.01"}))
        assert not result.passed
        assert result.evidence[0].error_type == "payment_mismatch"

    def test_over_refund_is_detected(self) -> None:
        rows = _rows(500)
        refund = next((r for r in rows if r["event_type"] == "refunds"), None)
        assert refund is not None
        refund["payload"]["amount"] = "999999.00"
        result = FinancialReconciliationCheck().run(_ctx(rows, config={"tolerance": "0.01"}))
        assert not result.passed

    def test_cent_level_tolerance_is_respected(self) -> None:
        rows = _rows(400)
        payment = next(row for row in rows if row["event_type"] == "payments")
        order_id = payment["payload"]["order_id"]
        order = next(
            row
            for row in rows
            if row["event_type"] == "orders" and row["payload"].get("order_id") == order_id
        )
        # One cent out: inside tolerance, so not an incident.
        payment["payload"]["amount"] = str(
            Decimal(order["payload"]["gross_amount"]) + Decimal("0.01")
        )
        assert FinancialReconciliationCheck().run(_ctx(rows, config={"tolerance": "0.01"})).passed


class TestDownstreamCorruption:
    def test_row_count_mismatch_is_detected(self) -> None:
        result = DownstreamCorruptionCheck().run(
            _ctx(_rows(10), reference={"expected_row_count": 25})
        )
        assert not result.passed
        assert result.evidence[0].error_type == "row_count_mismatch"

    def test_total_mismatch_is_detected(self) -> None:
        result = DownstreamCorruptionCheck().run(
            _ctx(
                _rows(10),
                config={"tolerance": "0.01"},
                reference={"expected_total": "100.00", "observed_total": "250.00"},
            )
        )
        assert not result.passed
        assert result.evidence[0].error_type == "total_mismatch"

    def test_matching_partition_passes(self) -> None:
        rows = _rows(10)
        result = DownstreamCorruptionCheck().run(
            _ctx(
                rows,
                reference={
                    "expected_row_count": len(rows),
                    "expected_total": "100.00",
                    "observed_total": "100.00",
                },
            )
        )
        assert result.passed


class TestEvidenceCapping:
    def test_evidence_is_capped_with_an_exact_count(self) -> None:
        """An incident listing 100k rows is unreadable; counts stay exact."""
        rows = _rows(400)
        for row in rows:
            if row["event_type"] == "orders":
                row["payload"].pop("customer_id", None)

        result = MissingRequiredFieldCheck().run(_ctx(rows))
        assert len(result.evidence) <= MAX_EVIDENCE_ROWS + 1
        assert result.evidence[-1].error_type == "evidence_truncated"
        assert result.rows_failed > MAX_EVIDENCE_ROWS


class TestConfiguration:
    def test_the_shipped_config_loads(self) -> None:
        config = load_config()
        assert len(config) == 11
        assert config.by_id("financial_reconciliation").severity is Severity.CRITICAL

    def test_money_is_marked_ineligible_in_config(self) -> None:
        config = load_config()
        assert config.by_id("financial_reconciliation").recovery_eligible is False
        assert config.by_id("schema_incompatible").recovery_eligible is False

    def test_unknown_failure_category_is_rejected(self) -> None:
        with pytest.raises(ConfigError, match="unknown failure_category"):
            parse_config(
                {
                    "version": 1,
                    "checks": [
                        {"check_id": "x", "description": "d", "failure_category": "NONSENSE"}
                    ],
                }
            )

    def test_unknown_severity_is_rejected(self) -> None:
        with pytest.raises(ConfigError, match="unknown severity"):
            parse_config(
                {
                    "version": 1,
                    "checks": [
                        {
                            "check_id": "x",
                            "description": "d",
                            "failure_category": "NULL_VIOLATION",
                            "severity": "APOCALYPTIC",
                        }
                    ],
                }
            )

    def test_duplicate_check_ids_are_rejected(self) -> None:
        entry = {"check_id": "x", "description": "d", "failure_category": "NULL_VIOLATION"}
        with pytest.raises(ConfigError, match="duplicate check_id"):
            parse_config({"version": 1, "checks": [entry, dict(entry)]})

    def test_unsupported_version_is_rejected(self) -> None:
        with pytest.raises(ConfigError, match="unsupported config version"):
            parse_config({"version": 99, "checks": []})

    def test_empty_check_list_is_rejected(self) -> None:
        with pytest.raises(ConfigError, match="non-empty list"):
            parse_config({"version": 1, "checks": []})

    def test_missing_file_is_reported_clearly(self) -> None:
        with pytest.raises(ConfigError, match="not found"):
            load_config("configs/does-not-exist.yml")


class TestEngineWiring:
    def test_configured_check_without_an_implementation_is_refused(self) -> None:
        """A configured check with no code looks exactly like one that always
        passes, which is the worst failure mode for a quality system."""
        config = parse_config(
            {
                "version": 1,
                "checks": [
                    {
                        "check_id": "imaginary_check",
                        "description": "not implemented",
                        "failure_category": "NULL_VIOLATION",
                    }
                ],
            }
        )
        with pytest.raises(ConfigError, match="no implementation"):
            QualityEngine(config)

    def test_every_implementation_is_configured(self) -> None:
        """The reverse gap: code with no config never runs."""
        config = load_config()
        configured = {entry.check_id for entry in config.checks}
        implemented = set(build_registry())
        assert implemented <= configured, implemented - configured

    def test_only_filter_restricts_which_checks_run(self) -> None:
        engine = QualityEngine()
        report = engine.evaluate(_ctx(_rows(50)), only=["freshness"])
        assert [result.check_id for result in report.results] == ["freshness"]

    def test_disabled_checks_do_not_run(self) -> None:
        config = parse_config(
            {
                "version": 1,
                "checks": [
                    {
                        "check_id": "freshness",
                        "description": "d",
                        "failure_category": "FRESHNESS_VIOLATION",
                        "enabled": False,
                    }
                ],
            }
        )
        engine = QualityEngine(config)
        assert engine.evaluate(_ctx(_rows(10))).results == ()

    def test_each_check_sees_only_its_own_config(self) -> None:
        engine = QualityEngine()
        report = engine.evaluate(_ctx(_rows(50)))
        freshness = report.result_for("freshness")
        assert freshness is not None
        assert freshness.expected_value == Decimal("900")  # 15 minutes, from config
