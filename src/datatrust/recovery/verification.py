"""Independent verification that a repair actually worked.

Deliberately *not* a re-run of the quality checks that raised the incident.
Those checks are what the repair was aimed at; passing them again proves the
repair hit its target, not that the data is right. Verification instead
reconciles the repaired data against immutable raw evidence, at two levels:

* **record level** — the rows that should exist do, exactly once
* **aggregate level** — the totals those rows sum to match the source

Both must hold. Either alone is a well-known way to ship broken data.
"""

from __future__ import annotations

import time
from collections import Counter
from collections.abc import Sequence
from decimal import Decimal
from typing import Any
from uuid import UUID

from datatrust.logging import get_logger
from datatrust.recovery.models import VerificationCheck, VerificationOutcome

logger = get_logger(__name__)

MONEY_TOLERANCE = Decimal("0.01")
"""Cent-level only. Anything larger is a real discrepancy, not rounding."""


def _amount(row: dict[str, Any]) -> Decimal:
    """Monetary value of a row, whatever kind of event it is."""
    nested = row.get("payload")
    payload: dict[str, Any] = nested if isinstance(nested, dict) else row
    for name in ("gross_amount", "amount"):
        if name in payload:
            try:
                return Decimal(str(payload[name]))
            except (TypeError, ValueError):
                return Decimal(0)
    return Decimal(0)


def verify_against_source(
    *,
    incident_id: UUID,
    recovered: Sequence[dict[str, Any]],
    source: Sequence[dict[str, Any]],
    recovery_run_id: UUID | None = None,
    key: str = "idempotency_key",
) -> VerificationOutcome:
    """Reconcile repaired rows against the trusted source rows.

    ``source`` is raw evidence, which is append-only and therefore safe to
    treat as ground truth. ``recovered`` is whatever the repair produced.
    """
    started = time.perf_counter()
    outcome = VerificationOutcome(incident_id=incident_id, recovery_run_id=recovery_run_id)

    source_keys = Counter(str(row.get(key)) for row in source)
    recovered_keys = Counter(str(row.get(key)) for row in recovered)

    # --- record level ----------------------------------------------------
    missing = sorted(set(source_keys) - set(recovered_keys))
    outcome.add(
        VerificationCheck(
            name="no_missing_records",
            level="record",
            passed=not missing,
            expected=len(source_keys),
            observed=len(recovered_keys),
            message=(
                f"{len(missing)} source record(s) absent after recovery"
                if missing
                else "every source record is present"
            ),
        )
    )

    duplicated = sorted(k for k, count in recovered_keys.items() if count > 1)
    outcome.add(
        VerificationCheck(
            name="no_duplicate_records",
            level="record",
            passed=not duplicated,
            expected=0,
            observed=len(duplicated),
            message=(
                f"{len(duplicated)} key(s) appear more than once after recovery"
                if duplicated
                else "no key appears twice"
            ),
        )
    )

    # A repair that invents rows is as wrong as one that loses them, and is
    # harder to notice because every count looks healthy or better.
    invented = sorted(set(recovered_keys) - set(source_keys))
    outcome.add(
        VerificationCheck(
            name="no_invented_records",
            level="record",
            passed=not invented,
            expected=0,
            observed=len(invented),
            message=(
                f"{len(invented)} record(s) exist after recovery with no source"
                if invented
                else "every recovered record traces to a source record"
            ),
        )
    )

    # --- aggregate level --------------------------------------------------
    source_total = sum((_amount(row) for row in source), start=Decimal("0.00"))
    recovered_total = sum((_amount(row) for row in recovered), start=Decimal("0.00"))
    gap = abs(source_total - recovered_total)
    outcome.add(
        VerificationCheck(
            name="monetary_total_matches",
            level="aggregate",
            passed=gap <= MONEY_TOLERANCE,
            expected=source_total,
            observed=recovered_total,
            message=(
                f"total differs from source by {gap}"
                if gap > MONEY_TOLERANCE
                else "totals agree within tolerance"
            ),
        )
    )

    outcome.add(
        VerificationCheck(
            name="row_count_matches",
            level="aggregate",
            passed=len(recovered) == len(source),
            expected=len(source),
            observed=len(recovered),
            message=(
                f"{len(recovered)} rows after recovery, source has {len(source)}"
                if len(recovered) != len(source)
                else "row counts agree"
            ),
        )
    )

    outcome.duration_ms = int((time.perf_counter() - started) * 1000)

    logger.info(
        "verification_complete",
        incident_id=str(incident_id),
        passed=outcome.passed,
        record_level=outcome.record_level_passed,
        aggregate_level=outcome.aggregate_level_passed,
        checks_run=outcome.checks_run,
        checks_failed=outcome.checks_failed,
    )
    return outcome


def verify_no_duplicate_effect(
    *,
    incident_id: UUID,
    before: Sequence[dict[str, Any]],
    after: Sequence[dict[str, Any]],
    recovery_run_id: UUID | None = None,
) -> VerificationOutcome:
    """Assert a replay did not increase the data's financial effect.

    This is the property that makes replaying safe at all, so it is checked
    directly rather than inferred from the repair having "succeeded".
    """
    started = time.perf_counter()
    outcome = VerificationOutcome(incident_id=incident_id, recovery_run_id=recovery_run_id)

    before_total = sum((_amount(row) for row in before), start=Decimal("0.00"))
    after_total = sum((_amount(row) for row in after), start=Decimal("0.00"))

    outcome.add(
        VerificationCheck(
            name="row_count_did_not_grow",
            level="record",
            passed=len(after) <= len(before),
            expected=f"<= {len(before)}",
            observed=len(after),
            message=(
                f"replay added {len(after) - len(before)} row(s)"
                if len(after) > len(before)
                else "replay added no rows"
            ),
        )
    )
    outcome.add(
        VerificationCheck(
            name="financial_effect_did_not_grow",
            level="aggregate",
            passed=after_total <= before_total + MONEY_TOLERANCE,
            expected=f"<= {before_total}",
            observed=after_total,
            message=(
                f"replay increased the total by {after_total - before_total}"
                if after_total > before_total + MONEY_TOLERANCE
                else "replay did not increase the total"
            ),
        )
    )

    outcome.duration_ms = int((time.perf_counter() - started) * 1000)
    return outcome
