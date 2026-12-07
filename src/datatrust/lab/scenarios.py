"""The eight reproducible failure scenarios.

Each one states a prediction up front, breaks something specific, then checks
what the system actually did. The predictions are not all "it gets fixed":
scenario 7 predicts that the system *refuses* to repair a financial
discrepancy, and passes only if it does refuse.
"""

from __future__ import annotations

import copy
import json
import time
from collections.abc import Callable
from datetime import timedelta
from decimal import Decimal
from typing import Any

from datatrust.enums import FailureCategory
from datatrust.errors import RecoveryNotEligibleError
from datatrust.incidents.state import IncidentState
from datatrust.lab.harness import DATASET, PARTITION, LabContext, build_context
from datatrust.lab.models import ScenarioResult, ScenarioStatus
from datatrust.logging import get_logger
from datatrust.quality.base import CheckContext
from datatrust.recovery.models import RecoveryStrategyName

logger = get_logger(__name__)


def _result(scenario_id: str, name: str, expected: str, policy: str) -> ScenarioResult:
    return ScenarioResult(
        scenario_id=scenario_id,
        name=name,
        expected_behaviour=expected,
        recovery_policy=policy,
    )


def _total(rows: list[dict[str, Any]]) -> Decimal:
    total = Decimal("0.00")
    for row in rows:
        payload = row.get("payload", row)
        value = payload.get("gross_amount") or payload.get("amount")
        if value is not None:
            total += Decimal(str(value))
    return total


# --------------------------------------------------------------------------
# 1. Duplicate events
# --------------------------------------------------------------------------
def scenario_duplicate_events(lab: LabContext) -> ScenarioResult:
    result = _result(
        "S1",
        "Duplicate events",
        "Duplicates are absorbed by the idempotency constraint and produce no "
        "duplicate analytical effect.",
        "Automatic: deduplicate. Replaying is safe because writes are idempotent.",
    )
    envelopes = lab.orders(60)
    lab.publish(envelopes)
    lab.ingest()

    stored_before = len(lab.repository.raw_events)
    total_before = _total(lab.stored_rows())

    # The same events again, exactly as at-least-once delivery permits.
    lab.publish(envelopes)
    outcomes = lab.ingest()

    duplicates = sum(outcome.duplicate_count for outcome in outcomes)
    accepted = sum(outcome.accepted_count for outcome in outcomes)

    result.expect(
        "every redelivered event is counted as a duplicate",
        expected=len(envelopes),
        observed=duplicates,
    )
    result.expect("no redelivered event is stored again", expected=0, observed=accepted)
    result.expect(
        "stored row count is unchanged",
        expected=stored_before,
        observed=len(lab.repository.raw_events),
    )
    result.expect(
        "financial total is unchanged", expected=total_before, observed=_total(lab.stored_rows())
    )
    result.expect(
        "duplicates are not misreported as quarantine",
        expected=0,
        observed=sum(o.quarantined_count for o in outcomes),
    )
    result.duplicates_prevented = duplicates
    result.note("The unique constraint, not application logic, is what absorbs these.")
    return result


# --------------------------------------------------------------------------
# 2. Schema drift
# --------------------------------------------------------------------------
def scenario_schema_drift(lab: LabContext) -> ScenarioResult:
    result = _result(
        "S2",
        "Schema drift",
        "An unregistered schema version is quarantined, never silently accepted, "
        "and is escalated for a human decision.",
        "Manual review. Deciding what a new field means is a human judgement.",
    )
    good = lab.orders(20)
    lab.publish(good)

    drifted = json.loads(good[0].model_dump_json())
    drifted["schema_version"] = 42
    drifted["payload"]["schema_version"] = 42
    drifted["event_id"] = "evt-drifted"
    lab.publish_raw([json.dumps(drifted).encode()])

    outcomes = lab.ingest()

    result.expect(
        "the drifted event is quarantined",
        expected=1,
        observed=sum(o.quarantined_count for o in outcomes),
    )
    result.expect(
        "valid events are unaffected",
        expected=len(good),
        observed=sum(o.accepted_count for o in outcomes),
    )
    result.expect_true(
        "quarantine records it as schema drift",
        observed=FailureCategory.SCHEMA_DRIFT.value in lab.quarantine_categories(),
    )
    result.expect_true(
        "the drifted event never reached storage",
        observed=all(e.event_id != "evt-drifted" for e in lab.repository.raw_events.values()),
    )

    incident = _incident_from(lab, FailureCategory.SCHEMA_DRIFT, "schema_incompatible")
    result.incident_state = incident.state.value
    result.incident_trail = ["DETECTED", *incident.state_history]
    result.expect(
        "policy refuses automatic repair", expected=False, observed=incident.recovery_eligible
    )
    result.expect(
        "the incident awaits a human",
        expected=IncidentState.MANUAL_REVIEW.value,
        observed=incident.state.value,
    )

    result.detection_evidence = [
        {"field_path": r.evidence[0]["field_path"], "message": r.evidence[0]["message"]}
        for r in lab.quarantined[:3]
        if r.evidence
    ]
    return result


# --------------------------------------------------------------------------
# 3. Missing required fields
# --------------------------------------------------------------------------
def scenario_missing_fields(lab: LabContext) -> ScenarioResult:
    result = _result(
        "S3",
        "Missing required fields",
        "Records missing a required identifier are quarantined with field-level "
        "evidence and never enter trusted storage.",
        "Manual review. A corrected record must be republished upstream.",
    )
    good = lab.orders(20)
    lab.publish(good)

    broken: list[bytes] = []
    for index in range(3):
        document = json.loads(good[index].model_dump_json())
        del document["payload"]["customer_id"]
        document["event_id"] = f"evt-broken-{index}"
        broken.append(json.dumps(document).encode())
    lab.publish_raw(broken)

    outcomes = lab.ingest()

    result.expect(
        "every broken record is quarantined",
        expected=3,
        observed=sum(o.quarantined_count for o in outcomes),
    )
    result.expect(
        "valid records still land",
        expected=len(good),
        observed=sum(o.accepted_count for o in outcomes),
    )
    result.expect_true(
        "evidence names the missing field",
        observed=any(
            item["field_path"] == "customer_id"
            for record in lab.quarantined
            for item in record.evidence
        ),
    )
    result.expect_true(
        "no broken record reached trusted storage",
        observed=not any(
            event.event_id.startswith("evt-broken") for event in lab.repository.raw_events.values()
        ),
    )
    result.expect_true(
        "the original bytes are kept as evidence",
        observed=all(record.raw_payload for record in lab.quarantined),
    )

    incident = _incident_from(lab, FailureCategory.MISSING_REQUIRED_FIELD, "missing_required_field")
    result.incident_state = incident.state.value
    result.incident_trail = ["DETECTED", *incident.state_history]
    result.expect_true(
        "the trail shows the records were isolated",
        observed="QUARANTINED" in incident.state_history,
    )
    result.detection_evidence = [
        item for record in lab.quarantined[:2] for item in record.evidence[:2]
    ]
    return result


# --------------------------------------------------------------------------
# 4. Late-arriving data
# --------------------------------------------------------------------------
def scenario_late_data(lab: LabContext) -> ScenarioResult:
    result = _result(
        "S4",
        "Late-arriving data",
        "Events far behind the watermark are detected, and the affected "
        "aggregate is rebuilt rather than incrementally updated.",
        "Automatic: rebuild_partition, which is safe because evidence is immutable.",
    )
    envelopes = lab.orders(40)
    lab.publish(envelopes)
    lab.ingest()

    rows = lab.stored_rows()
    # Push a few events far behind their ingestion time.
    for row in rows[:5]:
        row["event_timestamp"] = row["ingestion_timestamp"] - timedelta(days=3)

    report = lab.quality.evaluate(
        CheckContext(
            dataset=DATASET,
            rows=rows,
            partition_key=PARTITION,
            reference={"now": max(r["ingestion_timestamp"] for r in rows)},
        ),
        only=["late_arrival"],
    )
    failures = report.failures
    result.expect("lateness is detected", expected=1, observed=len(failures))
    if not failures:
        return result

    failure = failures[0]
    result.expect("every late event is counted", expected=5, observed=failure.rows_failed)
    result.expect_true(
        "evidence says a rebuild is required",
        observed=any("rebuilt" in item.message for item in failure.evidence),
    )
    result.detection_evidence = failure.evidence_dicts[:3]

    incident = lab.incidents.from_result(failure)
    result.incident_state = incident.state.value
    result.expect(
        "policy permits automatic repair", expected=True, observed=incident.recovery_eligible
    )
    result.expect(
        "the strategy is a rebuild",
        expected=RecoveryStrategyName.REBUILD_PARTITION.value,
        observed=incident.recovery_strategy,
    )

    _seed_source(lab, rows)
    incident.affected_partitions = [PARTITION]
    recovery = lab.recovery.recover(incident)
    _record_recovery(result, recovery, incident)
    result.expect("the incident resolves", expected=True, observed=recovery.resolved)
    return result


# --------------------------------------------------------------------------
# 5. Consumer interruption
# --------------------------------------------------------------------------
def scenario_consumer_interruption(lab: LabContext) -> ScenarioResult:
    result = _result(
        "S5",
        "Consumer interruption",
        "A consumer killed between the durable write and the offset commit "
        "resumes without losing events or double-counting them.",
        "Automatic: the durable checkpoint lets the replay be skipped entirely.",
    )
    envelopes = lab.orders(50)
    lab.publish(envelopes)

    pipeline = lab.pipeline()
    outcome = pipeline.run_once()
    stored_before = len(lab.repository.raw_events)
    total_before = _total(lab.stored_rows())

    # The crash: data is durable, but the broker never learned the offsets.
    consumer = lab.consumer
    consumer.commit(dict.fromkeys(consumer.assignment(), 0))
    consumer.seek_to_committed()

    result.expect_true(
        "the batch was durable before the crash", observed=outcome.accepted_count > 0
    )

    advanced = pipeline.reconcile_offsets()
    result.expect_true("reconciliation notices our checkpoint is ahead", observed=bool(advanced))

    consumer.seek_to_committed()
    after = pipeline.run()
    replayed = sum(o.record_count for o in after)

    result.expect("no event is replayed after reconciliation", expected=0, observed=replayed)
    result.expect(
        "no event is lost", expected=stored_before, observed=len(lab.repository.raw_events)
    )
    result.expect(
        "the financial total is unchanged",
        expected=total_before,
        observed=_total(lab.stored_rows()),
    )
    result.note(
        "Delivery is at-least-once. Safety comes from idempotent writes plus a "
        "durable offset checkpoint, not from exactly-once delivery."
    )
    return result


# --------------------------------------------------------------------------
# 6. Processing failure
# --------------------------------------------------------------------------
def scenario_processing_failure(lab: LabContext) -> ScenarioResult:
    result = _result(
        "S6",
        "Processing failure",
        "A failure mid-batch rolls the whole batch back, leaves offsets "
        "uncommitted, and the batch is redelivered and succeeds.",
        "Automatic: bounded retry, safe because the write path is idempotent.",
    )
    lab.publish(lab.orders(30))
    pipeline = lab.pipeline()
    consumer = lab.consumer

    original = lab.repository.insert_quarantine
    calls = {"n": 0}

    def explode(*_args: object, **_kwargs: object) -> int:
        calls["n"] += 1
        msg = "injected transformation failure"
        raise RuntimeError(msg)

    lab.repository.insert_quarantine = explode  # type: ignore[method-assign]
    raised = False
    try:
        pipeline.run_once()
    except RuntimeError:
        raised = True
    finally:
        lab.repository.insert_quarantine = original  # type: ignore[method-assign]

    result.expect_true("the injected failure propagated", observed=raised)
    result.expect("nothing was persisted", expected=0, observed=len(lab.repository.raw_events))
    result.expect("no batch row survived", expected=0, observed=len(lab.repository.batches))
    result.expect(
        "offsets did not advance",
        expected=0,
        observed=sum(consumer.committed(consumer.assignment()).values()),
    )
    result.expect_true("the transaction rolled back", observed=lab.repository.rollback_count >= 1)

    # Redelivery: the records were never acknowledged, so they are still there.
    consumer.seek_to_committed()
    outcomes = pipeline.run()
    result.expect(
        "the retry stores every record",
        expected=30,
        observed=sum(o.accepted_count for o in outcomes),
    )
    result.recovery_attempted = True
    result.recovery_succeeded = True
    result.records_repaired = sum(o.accepted_count for o in outcomes)
    return result


# --------------------------------------------------------------------------
# 7. Financial reconciliation
# --------------------------------------------------------------------------
def scenario_financial_mismatch(lab: LabContext) -> ScenarioResult:
    result = _result(
        "S7",
        "Financial reconciliation failure",
        "A payment disagreeing with its order is detected and escalated. The "
        "system must REFUSE to repair it automatically.",
        "Manual review, always. Choosing between two totals is a human judgement.",
    )
    generator = lab.generator
    envelopes = generator.generate(600)
    rows: list[dict[str, Any]] = [
        {
            "event_id": e.event_id,
            "event_type": e.event_type.value,
            "schema_version": e.schema_version,
            "entity_id": e.entity_id,
            "event_timestamp": e.event_timestamp,
            "ingestion_timestamp": e.ingestion_timestamp,
            "idempotency_key": e.idempotency_key,
            "payload": copy.deepcopy(e.payload),
        }
        for e in envelopes
    ]
    payment = next((r for r in rows if r["event_type"] == "payments"), None)
    if payment is None:
        result.note("generator produced no payments; cannot stage the mismatch")
        return result

    order_id = payment["payload"]["order_id"]
    payment["payload"]["amount"] = "1.00"
    for row in rows:
        if row["event_type"] == "orders" and row["payload"].get("order_id") == order_id:
            row["payload"]["gross_amount"] = "500.00"

    report = lab.quality.evaluate(
        CheckContext(
            dataset=DATASET,
            rows=rows,
            partition_key=PARTITION,
            reference={"now": max(r["ingestion_timestamp"] for r in rows)},
        ),
        only=["financial_reconciliation"],
    )
    failures = report.failures
    result.expect("the discrepancy is detected", expected=1, observed=len(failures))
    if not failures:
        return result

    failure = failures[0]
    result.detection_evidence = failure.evidence_dicts[:3]
    result.expect_true(
        "evidence quantifies the gap",
        observed=any("difference" in i.message or "exceed" in i.message for i in failure.evidence),
    )

    incident = lab.incidents.from_result(failure)
    result.incident_state = incident.state.value
    result.incident_trail = ["DETECTED", *incident.state_history]
    result.expect("severity is critical", expected="CRITICAL", observed=incident.severity.value)
    result.expect(
        "automatic repair is refused", expected=False, observed=incident.recovery_eligible
    )
    result.expect(
        "it goes to a human",
        expected=IncidentState.MANUAL_REVIEW.value,
        observed=incident.state.value,
    )

    # The strongest assertion: even asked directly, the engine must refuse.
    refused = False
    try:
        lab.recovery.recover(incident)
    except RecoveryNotEligibleError:
        refused = True
    result.expect_true("the engine refuses even when asked directly", observed=refused)
    result.note("Refusing to repair is the correct behaviour here, not a limitation.")
    return result


# --------------------------------------------------------------------------
# 8. Downstream corruption
# --------------------------------------------------------------------------
def scenario_downstream_corruption(lab: LabContext) -> ScenarioResult:
    result = _result(
        "S8",
        "Downstream data corruption",
        "A corrupted curated partition fails reconciliation and is rebuilt from "
        "immutable raw evidence, restoring the exact totals.",
        "Automatic: rebuild_partition, verified at record and aggregate level.",
    )
    envelopes = lab.orders(80)
    lab.publish(envelopes)
    lab.ingest()

    rows = lab.stored_rows()
    _seed_source(lab, rows)
    truth_total = _total(rows)
    truth_count = len(rows)

    # Corrupt it two ways at once: drop rows and inflate an amount.
    damaged = [copy.deepcopy(row) for row in rows[: truth_count - 20]]
    damaged[0]["payload"] = {**damaged[0]["payload"], "gross_amount": "99999.00"}
    lab.source.corrupt_curated(DATASET, PARTITION, damaged)
    observed_total = _total(lab.source.curated_rows_for(dataset=DATASET, partitions=[PARTITION]))

    report = lab.quality.evaluate(
        CheckContext(
            dataset=DATASET,
            rows=lab.source.curated_rows_for(dataset=DATASET, partitions=[PARTITION]),
            partition_key=PARTITION,
            reference={
                "expected_row_count": truth_count,
                "expected_total": str(truth_total),
                "observed_total": str(observed_total),
                "now": max(r["ingestion_timestamp"] for r in rows),
            },
        ),
        only=["downstream_corruption"],
    )
    failures = report.failures
    result.expect("corruption is detected", expected=1, observed=len(failures))
    if not failures:
        return result

    failure = failures[0]
    result.detection_evidence = failure.evidence_dicts
    result.expect(
        "both the row count and the total are flagged", expected=2, observed=len(failure.evidence)
    )

    incident = lab.incidents.from_result(failure)
    incident.affected_partitions = [PARTITION]
    result.expect(
        "a rebuild is authorised",
        expected=RecoveryStrategyName.REBUILD_PARTITION.value,
        observed=incident.recovery_strategy,
    )

    snapshot = lab.source.evidence_snapshot()
    recovery = lab.recovery.recover(incident)
    _record_recovery(result, recovery, incident)

    restored = lab.source.curated_rows_for(dataset=DATASET, partitions=[PARTITION])
    result.expect("every row is restored", expected=truth_count, observed=len(restored))
    result.expect("the total is restored exactly", expected=truth_total, observed=_total(restored))
    result.expect("verification passed", expected=True, observed=recovery.resolved)
    result.expect(
        "the incident is resolved",
        expected=IncidentState.RESOLVED.value,
        observed=incident.state.value,
    )

    evidence_intact = True
    try:
        lab.source.assert_evidence_unchanged(snapshot)
    except Exception:
        evidence_intact = False
    result.expect_true("raw evidence was never rewritten", observed=evidence_intact)
    return result


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------
def _incident_from(lab: LabContext, category: FailureCategory, check_id: str) -> Any:
    """Raise an incident from what quarantine actually holds."""
    from datatrust.quality.base import CheckResult, Evidence

    matching = [r for r in lab.quarantined if r.failure_category is category]
    evidence = [
        Evidence(
            field_path=item["field_path"],
            message=item["message"],
            error_type=item["error_type"],
            observed=item.get("observed"),
        )
        for record in matching[:5]
        for item in record.evidence[:2]
    ] or [Evidence("<root>", f"{category.value} detected", "lab")]

    return lab.incidents.from_result(
        CheckResult(
            check_id=check_id,
            dataset=DATASET,
            passed=False,
            failure_category=category,
            evidence=evidence,
            rows_scanned=len(lab.repository.raw_events) + len(matching),
            rows_failed=len(matching),
            partition_key=PARTITION,
        )
    )


def _seed_source(lab: LabContext, rows: list[dict[str, Any]]) -> None:
    lab.source.add_evidence(DATASET, PARTITION, rows)
    lab.source.set_curated(DATASET, PARTITION, rows)


def _record_recovery(result: ScenarioResult, recovery: Any, incident: Any) -> None:
    result.recovery_attempted = True
    result.recovery_succeeded = recovery.recovery.succeeded if recovery.recovery else None
    result.records_repaired = recovery.recovery.records_repaired if recovery.recovery else 0
    result.duplicates_prevented = recovery.recovery.duplicates_prevented if recovery.recovery else 0
    result.verification_passed = recovery.verification.passed if recovery.verification else None
    result.incident_state = incident.state.value
    result.incident_trail = ["DETECTED", *incident.state_history]


SCENARIOS: dict[str, tuple[str, Callable[[LabContext], ScenarioResult]]] = {
    "S1": ("Duplicate events", scenario_duplicate_events),
    "S2": ("Schema drift", scenario_schema_drift),
    "S3": ("Missing required fields", scenario_missing_fields),
    "S4": ("Late-arriving data", scenario_late_data),
    "S5": ("Consumer interruption", scenario_consumer_interruption),
    "S6": ("Processing failure", scenario_processing_failure),
    "S7": ("Financial reconciliation failure", scenario_financial_mismatch),
    "S8": ("Downstream data corruption", scenario_downstream_corruption),
}


def run_scenario(scenario_id: str, *, seed: int = 20261206) -> ScenarioResult:
    """Run one scenario in a freshly built, isolated lab."""
    if scenario_id not in SCENARIOS:
        known = ", ".join(sorted(SCENARIOS))
        msg = f"unknown scenario {scenario_id!r}; known scenarios: {known}"
        raise KeyError(msg)

    name, function = SCENARIOS[scenario_id]
    lab = build_context(seed=seed)
    started = time.perf_counter()
    try:
        result = function(lab)
    except Exception as exc:
        result = _result(scenario_id, name, "", "")
        result.error = f"{type(exc).__name__}: {exc}"
        logger.error("scenario_errored", scenario_id=scenario_id, exc_info=True)
    result.duration_ms = int((time.perf_counter() - started) * 1000)
    return result.finalise()


def run_all(*, seed: int = 20261206) -> list[ScenarioResult]:
    """Run every scenario, each in its own isolated lab."""
    return [run_scenario(scenario_id, seed=seed) for scenario_id in sorted(SCENARIOS)]


def overall_status(results: list[ScenarioResult]) -> ScenarioStatus:
    if any(r.status is ScenarioStatus.ERRORED for r in results):
        return ScenarioStatus.ERRORED
    if any(r.status is ScenarioStatus.FAILED for r in results):
        return ScenarioStatus.FAILED
    if any(r.status is ScenarioStatus.INCONCLUSIVE for r in results):
        return ScenarioStatus.INCONCLUSIVE
    return ScenarioStatus.PASSED
