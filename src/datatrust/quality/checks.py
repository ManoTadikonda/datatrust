"""The check implementations.

Each check operates on rows shaped like ingested raw events::

    {"event_id", "event_type", "schema_version", "entity_id",
     "event_timestamp", "ingestion_timestamp", "idempotency_key", "payload"}

so the same check runs over a freshly consumed batch, a Parquet partition, or
a SQL result set without caring where the rows came from.

Checks report. They do not decide severity, eligibility, or whether to raise an
incident; that is policy and lives in configuration.
"""

from __future__ import annotations

import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, ClassVar

from datatrust.enums import FailureCategory
from datatrust.quality.base import CheckContext, CheckResult, Evidence

MAX_EVIDENCE_ROWS = 50
"""Cap on evidence items per result.

An incident listing a hundred thousand broken rows is unreadable and would
dominate the database. The counts stay exact; only the samples are capped.
"""


class BaseCheck:
    """Shared plumbing: timing, evidence capping, result construction."""

    check_id: str = ""
    failure_category: FailureCategory = FailureCategory.NULL_VIOLATION

    def run(self, context: CheckContext) -> CheckResult:
        started = time.perf_counter()
        evidence, rows_failed, observed, expected = self.evaluate(context)
        capped = evidence[:MAX_EVIDENCE_ROWS]
        if len(evidence) > MAX_EVIDENCE_ROWS:
            capped.append(
                Evidence(
                    field_path="<summary>",
                    message=(
                        f"{len(evidence) - MAX_EVIDENCE_ROWS} further failing "
                        f"row(s) omitted; counts above are exact"
                    ),
                    error_type="evidence_truncated",
                    observed=len(evidence),
                )
            )
        return CheckResult(
            check_id=self.check_id,
            dataset=context.dataset,
            # A check fails when it produced evidence, not when it counted
            # failing rows. Dataset-level checks — freshness, volume — fail
            # without any individual row being at fault, and an empty dataset
            # is the clearest case: stale with zero rows to blame.
            passed=not evidence,
            failure_category=self.failure_category,
            evidence=capped,
            rows_scanned=len(context.rows),
            rows_failed=rows_failed,
            observed_value=observed,
            expected_value=expected,
            partition_key=context.partition_key,
            duration_ms=int((time.perf_counter() - started) * 1000),
        )

    def evaluate(
        self, context: CheckContext
    ) -> tuple[list[Evidence], int, Decimal | None, Decimal | None]:
        """Return (evidence, failing row count, observed, expected)."""
        raise NotImplementedError


def payload_of(row: dict[str, Any]) -> dict[str, Any]:
    """The domain body of a row, whether or not it is nested."""
    payload = row.get("payload")
    return payload if isinstance(payload, dict) else row


def _entity(row: dict[str, Any]) -> str | None:
    value = row.get("entity_id")
    return str(value) if value is not None else None


def _as_decimal(value: Any) -> Decimal | None:
    try:
        return Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None


def _as_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return None
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    return None


class MissingRequiredFieldCheck(BaseCheck):
    """Required fields are present and not empty strings."""

    check_id = "missing_required_field"
    failure_category = FailureCategory.MISSING_REQUIRED_FIELD

    #: Per event type, the fields without which a row is unusable downstream.
    REQUIRED: ClassVar[dict[str, tuple[str, ...]]] = {
        "orders": ("order_id", "customer_id", "gross_amount", "order_timestamp"),
        "payments": ("payment_id", "order_id", "amount", "captured_at"),
        "refunds": ("refund_id", "payment_id", "amount", "refunded_at"),
        "customers": ("customer_id", "email", "updated_at"),
        "inventory": ("movement_id", "product_id", "moved_at"),
    }

    def evaluate(
        self, context: CheckContext
    ) -> tuple[list[Evidence], int, Decimal | None, Decimal | None]:
        evidence: list[Evidence] = []
        failed = 0
        for row in context.rows:
            payload = payload_of(row)
            required = self.REQUIRED.get(str(row.get("event_type", "")), ())
            missing = [
                name for name in required if payload.get(name) is None or payload.get(name) == ""
            ]
            if missing:
                failed += 1
                evidence.extend(
                    Evidence(
                        field_path=name,
                        message=f"required field {name!r} is missing or empty",
                        error_type="missing",
                        entity_id=_entity(row),
                    )
                    for name in missing
                )
        return evidence, failed, None, None


class NullViolationCheck(BaseCheck):
    """Fields that must never be null are not null."""

    check_id = "null_violation"
    failure_category = FailureCategory.NULL_VIOLATION

    def evaluate(
        self, context: CheckContext
    ) -> tuple[list[Evidence], int, Decimal | None, Decimal | None]:
        columns: list[str] = list(context.setting("not_null_columns", []))
        evidence: list[Evidence] = []
        failed = 0
        if not columns:
            return evidence, 0, None, None
        for row in context.rows:
            payload = payload_of(row)
            nulls = [name for name in columns if name in payload and payload[name] is None]
            if nulls:
                failed += 1
                evidence.extend(
                    Evidence(
                        field_path=name,
                        message=f"{name!r} is null but declared NOT NULL",
                        error_type="null_violation",
                        entity_id=_entity(row),
                    )
                    for name in nulls
                )
        return evidence, failed, None, None


class DuplicateBusinessKeyCheck(BaseCheck):
    """Flags duplicate idempotency keys above a configured rate.

    Some duplication is normal: at-least-once delivery means a replay can
    legitimately redeliver events, and the unique constraint absorbs them. An
    incident is only warranted when the rate suggests a producer fault.
    """

    check_id = "duplicate_business_key"
    failure_category = FailureCategory.DUPLICATE_EVENT

    def evaluate(
        self, context: CheckContext
    ) -> tuple[list[Evidence], int, Decimal | None, Decimal | None]:
        threshold = Decimal(str(context.setting("rate_threshold", 0.02)))
        keys = Counter(
            str(row.get("idempotency_key"))
            for row in context.rows
            if row.get("idempotency_key") is not None
        )
        duplicates = {key: count for key, count in keys.items() if count > 1}
        extra = sum(count - 1 for count in duplicates.values())
        total = len(context.rows)
        rate = Decimal(extra) / Decimal(total) if total else Decimal(0)

        if rate <= threshold:
            return [], 0, rate, threshold

        evidence = [
            Evidence(
                field_path="idempotency_key",
                message=f"key seen {count} times in one batch",
                error_type="duplicate",
                observed=count,
                entity_id=key,
            )
            for key, count in sorted(duplicates.items(), key=lambda item: -item[1])
        ]
        return evidence, extra, rate, threshold


class NumericRangeCheck(BaseCheck):
    """Monetary and quantity fields fall inside plausible bounds."""

    check_id = "numeric_range"
    failure_category = FailureCategory.RANGE_VIOLATION

    def evaluate(
        self, context: CheckContext
    ) -> tuple[list[Evidence], int, Decimal | None, Decimal | None]:
        max_amount = context.decimal_setting("max_order_amount", "100000.00")
        min_amount = context.decimal_setting("min_amount", "0.00")
        max_quantity = int(context.setting("max_line_quantity", 1000))

        evidence: list[Evidence] = []
        failed = 0
        for row in context.rows:
            payload = payload_of(row)
            row_failed = False

            for field_name in ("gross_amount", "amount"):
                amount = _as_decimal(payload.get(field_name))
                if amount is None:
                    continue
                if amount < min_amount or amount > max_amount:
                    row_failed = True
                    evidence.append(
                        Evidence(
                            field_path=field_name,
                            message=f"{field_name} {amount} outside [{min_amount}, {max_amount}]",
                            error_type="out_of_range",
                            observed=amount,
                            entity_id=_entity(row),
                        )
                    )

            for line in payload.get("lines", []) or []:
                if not isinstance(line, dict):
                    continue
                quantity = line.get("quantity")
                if isinstance(quantity, int) and quantity > max_quantity:
                    row_failed = True
                    evidence.append(
                        Evidence(
                            field_path="lines.quantity",
                            message=f"quantity {quantity} exceeds maximum {max_quantity}",
                            error_type="out_of_range",
                            observed=quantity,
                            entity_id=_entity(row),
                        )
                    )

            if row_failed:
                failed += 1
        return evidence, failed, None, None


class ReferentialIntegrityCheck(BaseCheck):
    """Payments reference known orders; refunds reference known payments.

    A grace period is honoured: under partitioned delivery a payment can
    legitimately arrive before its order, and flagging that would produce
    constant false incidents.
    """

    check_id = "referential_integrity"
    failure_category = FailureCategory.REFERENTIAL_INTEGRITY

    def evaluate(
        self, context: CheckContext
    ) -> tuple[list[Evidence], int, Decimal | None, Decimal | None]:
        known_orders: set[str] = set(context.reference.get("order_ids", set()))
        known_payments: set[str] = set(context.reference.get("payment_ids", set()))
        grace = timedelta(minutes=int(context.setting("grace_period_minutes", 10)))
        now = context.reference.get("now") or datetime.now(UTC)

        evidence: list[Evidence] = []
        failed = 0
        for row in context.rows:
            payload = payload_of(row)
            event_type = str(row.get("event_type", ""))
            parent_field, known = (
                ("order_id", known_orders)
                if event_type == "payments"
                else ("payment_id", known_payments)
                if event_type == "refunds"
                else (None, None)
            )
            if parent_field is None or known is None:
                continue

            parent = payload.get(parent_field)
            if parent is None or str(parent) in known:
                continue

            event_time = _as_datetime(row.get("event_timestamp"))
            if event_time is not None and now - event_time < grace:
                # Still inside the window where the parent may yet arrive.
                continue

            failed += 1
            evidence.append(
                Evidence(
                    field_path=parent_field,
                    message=f"{event_type} references unknown {parent_field} {parent!r}",
                    error_type="dangling_reference",
                    observed=parent,
                    entity_id=_entity(row),
                )
            )
        return evidence, failed, None, None


class FreshnessCheck(BaseCheck):
    """The dataset has been updated within its SLA."""

    check_id = "freshness"
    failure_category = FailureCategory.FRESHNESS_VIOLATION

    def evaluate(
        self, context: CheckContext
    ) -> tuple[list[Evidence], int, Decimal | None, Decimal | None]:
        sla = timedelta(minutes=int(context.setting("sla_minutes", 15)))
        now = context.reference.get("now") or datetime.now(UTC)

        stamps = [
            stamp
            for stamp in (_as_datetime(row.get("ingestion_timestamp")) for row in context.rows)
            if stamp is not None
        ]
        if not stamps:
            return (
                [
                    Evidence(
                        field_path="ingestion_timestamp",
                        message="dataset has no timestamped rows to measure freshness from",
                        error_type="no_data",
                    )
                ],
                # No row is at fault; the dataset as a whole is.
                0,
                None,
                None,
            )

        latest = max(stamps)
        lag = now - latest
        observed = Decimal(str(round(lag.total_seconds(), 3)))
        expected = Decimal(str(sla.total_seconds()))
        if lag <= sla:
            return [], 0, observed, expected

        return (
            [
                Evidence(
                    field_path="ingestion_timestamp",
                    message=(
                        f"most recent row is {lag.total_seconds():.0f}s old, "
                        f"SLA is {sla.total_seconds():.0f}s"
                    ),
                    error_type="stale",
                    observed=latest.isoformat(),
                )
            ],
            0,
            observed,
            expected,
        )


class VolumeAnomalyCheck(BaseCheck):
    """Event volume sits inside the expected band.

    Needs a minimum sample: a standard-deviation band computed from three
    observations flags noise, not anomalies.
    """

    check_id = "volume_anomaly"
    failure_category = FailureCategory.VOLUME_ANOMALY

    def evaluate(
        self, context: CheckContext
    ) -> tuple[list[Evidence], int, Decimal | None, Decimal | None]:
        sigma = Decimal(str(context.setting("sigma", 3.0)))
        min_sample = int(context.setting("min_sample", 50))
        history: list[int] = list(context.reference.get("trailing_counts", []))
        observed = Decimal(len(context.rows))

        if len(history) < 3 or sum(history) < min_sample:
            return [], 0, observed, None

        mean = Decimal(sum(history)) / Decimal(len(history))
        variance = sum((Decimal(value) - mean) ** 2 for value in history) / Decimal(len(history))
        deviation = variance.sqrt()
        if deviation == 0:
            return [], 0, observed, mean

        distance = abs(observed - mean) / deviation
        if distance <= sigma:
            return [], 0, observed, mean

        return (
            [
                Evidence(
                    field_path="<volume>",
                    message=(
                        f"volume {observed} is {distance:.1f} standard deviations "
                        f"from the trailing mean {mean:.1f}"
                    ),
                    error_type="volume_anomaly",
                    observed=observed,
                )
            ],
            0,
            observed,
            mean,
        )


class LateArrivalCheck(BaseCheck):
    """Events arrive within the lateness watermark."""

    check_id = "late_arrival"
    failure_category = FailureCategory.LATE_ARRIVING_DATA

    def evaluate(
        self, context: CheckContext
    ) -> tuple[list[Evidence], int, Decimal | None, Decimal | None]:
        watermark = timedelta(minutes=int(context.setting("watermark_minutes", 60)))
        rebuild_after = timedelta(minutes=int(context.setting("rebuild_threshold_minutes", 1440)))

        evidence: list[Evidence] = []
        failed = 0
        worst = Decimal(0)
        for row in context.rows:
            event_time = _as_datetime(row.get("event_timestamp"))
            ingested = _as_datetime(row.get("ingestion_timestamp"))
            if event_time is None or ingested is None:
                continue
            lateness = ingested - event_time
            if lateness <= watermark:
                continue

            failed += 1
            worst = max(worst, Decimal(str(round(lateness.total_seconds(), 3))))
            evidence.append(
                Evidence(
                    field_path="event_timestamp",
                    message=(
                        f"event is {lateness.total_seconds():.0f}s late; "
                        + (
                            "beyond the rebuild threshold, so affected aggregates "
                            "must be rebuilt rather than incrementally updated"
                            if lateness > rebuild_after
                            else "inside the rebuild threshold"
                        )
                    ),
                    error_type="late_arrival",
                    observed=round(lateness.total_seconds()),
                    entity_id=_entity(row),
                )
            )
        return evidence, failed, worst or None, Decimal(str(watermark.total_seconds()))


class FinancialReconciliationCheck(BaseCheck):
    """Order, payment, and refund totals agree.

    Never auto-repaired: deciding which of two disagreeing totals is correct
    is a human judgement, and the configuration marks it ineligible.
    """

    check_id = "financial_reconciliation"
    failure_category = FailureCategory.FINANCIAL_RECONCILIATION

    def evaluate(
        self, context: CheckContext
    ) -> tuple[list[Evidence], int, Decimal | None, Decimal | None]:
        tolerance = context.decimal_setting("tolerance", "0.01")
        order_totals: dict[str, Decimal] = {}
        payment_totals: dict[str, Decimal] = {}
        refund_totals: dict[str, Decimal] = {}

        for row in context.rows:
            payload = payload_of(row)
            event_type = str(row.get("event_type", ""))
            if event_type == "orders":
                amount = _as_decimal(payload.get("gross_amount"))
                if amount is not None:
                    order_totals[str(payload.get("order_id"))] = amount
            elif event_type == "payments":
                amount = _as_decimal(payload.get("amount"))
                if amount is not None:
                    key = str(payload.get("order_id"))
                    payment_totals[key] = payment_totals.get(key, Decimal(0)) + amount
            elif event_type == "refunds":
                amount = _as_decimal(payload.get("amount"))
                if amount is not None:
                    key = str(payload.get("order_id"))
                    refund_totals[key] = refund_totals.get(key, Decimal(0)) + amount

        evidence: list[Evidence] = []
        failed = 0
        worst = Decimal(0)

        for order_id, ordered in order_totals.items():
            paid = payment_totals.get(order_id)
            if paid is None:
                continue
            gap = abs(paid - ordered)
            if gap > tolerance:
                failed += 1
                worst = max(worst, gap)
                evidence.append(
                    Evidence(
                        field_path="amount",
                        message=(
                            f"payments total {paid} but order gross is {ordered} (difference {gap})"
                        ),
                        error_type="payment_mismatch",
                        observed=gap,
                        entity_id=order_id,
                    )
                )

        for order_id, refunded in refund_totals.items():
            paid = payment_totals.get(order_id)
            if paid is None:
                continue
            if refunded - paid > tolerance:
                failed += 1
                worst = max(worst, refunded - paid)
                evidence.append(
                    Evidence(
                        field_path="amount",
                        message=f"refunds total {refunded} exceed payments {paid}",
                        error_type="over_refund",
                        observed=refunded - paid,
                        entity_id=order_id,
                    )
                )

        return evidence, failed, worst or None, tolerance


class SchemaCompatibilityCheck(BaseCheck):
    """Every row's schema version is registered and readable."""

    check_id = "schema_incompatible"
    failure_category = FailureCategory.SCHEMA_DRIFT

    def evaluate(
        self, context: CheckContext
    ) -> tuple[list[Evidence], int, Decimal | None, Decimal | None]:
        from datatrust.contracts.base import EventType
        from datatrust.contracts.registry import default_registry

        evidence: list[Evidence] = []
        failed = 0
        for row in context.rows:
            raw_type = str(row.get("event_type", ""))
            version = row.get("schema_version")
            try:
                event_type = EventType(raw_type)
            except ValueError:
                failed += 1
                evidence.append(
                    Evidence(
                        field_path="event_type",
                        message=f"unknown event type {raw_type!r}",
                        error_type="schema_incompatibility",
                        observed=raw_type,
                        entity_id=_entity(row),
                    )
                )
                continue

            if version not in default_registry.versions_for(event_type):
                failed += 1
                evidence.append(
                    Evidence(
                        field_path="schema_version",
                        message=(
                            f"{raw_type} v{version} is not registered; known versions: "
                            f"{default_registry.versions_for(event_type)}"
                        ),
                        error_type="schema_incompatibility",
                        observed=version,
                        entity_id=_entity(row),
                    )
                )
        return evidence, failed, None, None


class DownstreamCorruptionCheck(BaseCheck):
    """A curated partition reconciles against its trusted source.

    Compares a row count and a monetary total supplied as reference data. The
    rebuild strategy is safe precisely because raw evidence is immutable.
    """

    check_id = "downstream_corruption"
    failure_category = FailureCategory.DOWNSTREAM_CORRUPTION

    def evaluate(
        self, context: CheckContext
    ) -> tuple[list[Evidence], int, Decimal | None, Decimal | None]:
        expected_rows = context.reference.get("expected_row_count")
        expected_total = _as_decimal(context.reference.get("expected_total"))
        observed_total = _as_decimal(context.reference.get("observed_total"))
        tolerance = context.decimal_setting("tolerance", "0.01")

        evidence: list[Evidence] = []
        failed = 0

        if expected_rows is not None and len(context.rows) != int(expected_rows):
            evidence.append(
                Evidence(
                    field_path="<row_count>",
                    message=f"partition holds {len(context.rows)} rows, expected {expected_rows}",
                    error_type="row_count_mismatch",
                    observed=len(context.rows),
                )
            )

        if expected_total is not None and observed_total is not None:
            gap = abs(observed_total - expected_total)
            if gap > tolerance:
                evidence.append(
                    Evidence(
                        field_path="<total>",
                        message=(
                            f"partition total {observed_total} differs from trusted "
                            f"source {expected_total} by {gap}"
                        ),
                        error_type="total_mismatch",
                        observed=gap,
                    )
                )

        return evidence, failed, observed_total, expected_total


#: Every check, by id. The engine resolves configuration against this.
CHECK_CLASSES: tuple[type[BaseCheck], ...] = (
    MissingRequiredFieldCheck,
    NullViolationCheck,
    DuplicateBusinessKeyCheck,
    NumericRangeCheck,
    ReferentialIntegrityCheck,
    FreshnessCheck,
    VolumeAnomalyCheck,
    LateArrivalCheck,
    FinancialReconciliationCheck,
    SchemaCompatibilityCheck,
    DownstreamCorruptionCheck,
)


def build_registry() -> dict[str, BaseCheck]:
    """Instantiate every check, keyed by id."""
    return {cls.check_id: cls() for cls in CHECK_CLASSES}


__all__ = [
    "CHECK_CLASSES",
    "MAX_EVIDENCE_ROWS",
    "BaseCheck",
    "build_registry",
    "payload_of",
]
