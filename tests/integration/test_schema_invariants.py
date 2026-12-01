"""The schema's correctness claims, executed against a real PostgreSQL.

Every assertion here corresponds to a claim made in PLAN.md. Until these run,
those claims are design intent rather than verified behavior.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest

psycopg = pytest.importorskip("psycopg")

pytestmark = [pytest.mark.integration]

NOW = datetime(2026, 11, 23, 12, 0, tzinfo=UTC)


def _insert_raw(conn: Any, *, key: str = "a" * 64, event_id: str = "evt-1") -> None:
    conn.execute(
        """
        INSERT INTO datatrust.raw_events
            (idempotency_key, event_id, event_type, schema_version, entity_id,
             event_timestamp, ingestion_timestamp, payload)
        VALUES (%s, %s, 'orders', 1, 'ord-1', %s, %s, %s)
        """,
        (key, event_id, NOW, NOW, "{}"),
    )


def _new_incident(conn: Any, **overrides: Any) -> uuid.UUID:
    incident_id = overrides.pop("incident_id", uuid.uuid4())
    conn.execute(
        """
        INSERT INTO datatrust.incidents
            (incident_id, state, severity, failure_category, dataset)
        VALUES (%s, %s, 'HIGH', 'DUPLICATE_EVENT', 'analytics.fact_orders')
        """,
        (incident_id, overrides.get("state", "DETECTED")),
    )
    return incident_id


class TestSchemaShape:
    def test_both_schemas_exist(self, conn: Any) -> None:
        rows = conn.execute(
            "SELECT nspname FROM pg_namespace WHERE nspname IN ('datatrust', 'analytics')"
        ).fetchall()
        assert {row[0] for row in rows} == {"datatrust", "analytics"}

    def test_core_tables_exist(self, conn: Any) -> None:
        expected = {
            "raw_events",
            "quarantine",
            "processing_batches",
            "offset_checkpoints",
            "incidents",
            "incident_transitions",
            "recovery_runs",
            "verification_runs",
            "quality_checks",
            "quality_results",
        }
        rows = conn.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'datatrust'"
        ).fetchall()
        assert expected <= {row[0] for row in rows}

    def test_analytics_tables_exist(self, conn: Any) -> None:
        expected = {
            "fact_orders",
            "fact_order_lines",
            "fact_payments",
            "fact_refunds",
            "fact_inventory_movements",
            "dim_customers",
            "dim_products",
            "dim_date",
            "dataset_trust",
            "transform_watermarks",
        }
        rows = conn.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'analytics'"
        ).fetchall()
        assert expected <= {row[0] for row in rows}


class TestRawEventsAreImmutable:
    """PLAN.md: 'Raw evidence is immutable. Corrections never mutate raw rows.'"""

    def test_insert_works(self, conn: Any) -> None:
        _insert_raw(conn)
        count = conn.execute("SELECT count(*) FROM datatrust.raw_events").fetchone()[0]
        assert count == 1

    def test_update_is_rejected(self, conn: Any) -> None:
        _insert_raw(conn)
        with pytest.raises(psycopg.errors.RestrictViolation, match="append-only"):
            conn.execute("UPDATE datatrust.raw_events SET entity_id = 'tampered'")

    def test_delete_is_rejected(self, conn: Any) -> None:
        _insert_raw(conn)
        with pytest.raises(psycopg.errors.RestrictViolation, match="append-only"):
            conn.execute("DELETE FROM datatrust.raw_events")

    def test_duplicate_idempotency_key_is_rejected(self, conn: Any) -> None:
        """This constraint is what makes at-least-once delivery safe."""
        _insert_raw(conn, key="b" * 64, event_id="evt-1")
        with pytest.raises(psycopg.errors.UniqueViolation):
            _insert_raw(conn, key="b" * 64, event_id="evt-2")


class TestIncidentInvariants:
    """PLAN.md: 'An incident moves to RESOLVED only when verification passes.'"""

    def test_incident_can_be_created(self, conn: Any) -> None:
        incident_id = _new_incident(conn)
        state = conn.execute(
            "SELECT state FROM datatrust.incidents WHERE incident_id = %s", (incident_id,)
        ).fetchone()[0]
        assert state == "DETECTED"

    def test_resolved_without_verification_is_rejected(self, conn: Any) -> None:
        """The invariant that keeps the dashboard honest."""
        with pytest.raises(psycopg.errors.CheckViolation, match="resolved_requires_verification"):
            conn.execute(
                """
                INSERT INTO datatrust.incidents
                    (incident_id, state, severity, failure_category, dataset,
                     resolved_at, verification_passed)
                VALUES (%s, 'RESOLVED', 'HIGH', 'DUPLICATE_EVENT',
                        'analytics.fact_orders', %s, FALSE)
                """,
                (uuid.uuid4(), NOW),
            )

    def test_resolved_without_timestamp_is_rejected(self, conn: Any) -> None:
        with pytest.raises(psycopg.errors.CheckViolation, match="resolved_has_timestamp"):
            conn.execute(
                """
                INSERT INTO datatrust.incidents
                    (incident_id, state, severity, failure_category, dataset,
                     verification_passed)
                VALUES (%s, 'RESOLVED', 'HIGH', 'DUPLICATE_EVENT',
                        'analytics.fact_orders', TRUE)
                """,
                (uuid.uuid4(),),
            )

    def test_resolved_with_passing_verification_is_allowed(self, conn: Any) -> None:
        conn.execute(
            """
            INSERT INTO datatrust.incidents
                (incident_id, state, severity, failure_category, dataset,
                 resolved_at, verification_passed)
            VALUES (%s, 'RESOLVED', 'HIGH', 'DUPLICATE_EVENT',
                    'analytics.fact_orders', %s, TRUE)
            """,
            (uuid.uuid4(), NOW),
        )

    def test_state_change_without_audit_row_is_rejected(self, conn: Any) -> None:
        """PLAN.md: 'every transition writes an audit row'."""
        incident_id = _new_incident(conn)
        with pytest.raises(psycopg.errors.RestrictViolation, match="without an audit row"):
            conn.execute(
                "UPDATE datatrust.incidents SET state = 'TRIAGED' WHERE incident_id = %s",
                (incident_id,),
            )

    def test_state_change_with_audit_row_is_allowed(self, conn: Any) -> None:
        incident_id = _new_incident(conn)
        conn.execute(
            """
            INSERT INTO datatrust.incident_transitions
                (incident_id, from_state, to_state, actor, reason)
            VALUES (%s, 'DETECTED', 'TRIAGED', 'test', 'verifying the trigger')
            """,
            (incident_id,),
        )
        conn.execute(
            "UPDATE datatrust.incidents SET state = 'TRIAGED' WHERE incident_id = %s",
            (incident_id,),
        )
        state = conn.execute(
            "SELECT state FROM datatrust.incidents WHERE incident_id = %s", (incident_id,)
        ).fetchone()[0]
        assert state == "TRIAGED"

    def test_a_transition_must_actually_move(self, conn: Any) -> None:
        incident_id = _new_incident(conn)
        with pytest.raises(psycopg.errors.CheckViolation, match="actually_move"):
            conn.execute(
                """
                INSERT INTO datatrust.incident_transitions
                    (incident_id, from_state, to_state, actor, reason)
                VALUES (%s, 'DETECTED', 'DETECTED', 'test', 'no-op')
                """,
                (incident_id,),
            )


class TestVerificationInvariants:
    def test_passing_requires_both_levels(self, conn: Any) -> None:
        """Matching row counts with wrong sums is still broken data."""
        incident_id = _new_incident(conn)
        with pytest.raises(psycopg.errors.CheckViolation, match="requires_both_levels"):
            conn.execute(
                """
                INSERT INTO datatrust.verification_runs
                    (verification_id, incident_id, passed,
                     record_level_passed, aggregate_level_passed)
                VALUES (%s, %s, TRUE, TRUE, FALSE)
                """,
                (uuid.uuid4(), incident_id),
            )

    def test_failing_verification_requires_evidence(self, conn: Any) -> None:
        incident_id = _new_incident(conn)
        with pytest.raises(psycopg.errors.CheckViolation, match="failed_has_evidence"):
            conn.execute(
                """
                INSERT INTO datatrust.verification_runs
                    (verification_id, incident_id, passed,
                     record_level_passed, aggregate_level_passed)
                VALUES (%s, %s, FALSE, FALSE, TRUE)
                """,
                (uuid.uuid4(), incident_id),
            )


class TestQualityResultInvariants:
    def test_failing_check_requires_evidence(self, conn: Any) -> None:
        """A failing check with no evidence is unactionable."""
        conn.execute(
            """
            INSERT INTO datatrust.quality_checks (check_id, description, failure_category)
            VALUES ('q1', 'test check', 'NULL_VIOLATION')
            """
        )
        with pytest.raises(psycopg.errors.CheckViolation, match="failed_has_evidence"):
            conn.execute(
                """
                INSERT INTO datatrust.quality_results (check_id, dataset, passed)
                VALUES ('q1', 'analytics.fact_orders', FALSE)
                """
            )

    def test_rows_failed_cannot_exceed_rows_scanned(self, conn: Any) -> None:
        conn.execute(
            """
            INSERT INTO datatrust.quality_checks (check_id, description, failure_category)
            VALUES ('q2', 'test check', 'NULL_VIOLATION')
            """
        )
        with pytest.raises(psycopg.errors.CheckViolation, match="rows_sane"):
            conn.execute(
                """
                INSERT INTO datatrust.quality_results
                    (check_id, dataset, passed, rows_scanned, rows_failed)
                VALUES ('q2', 'analytics.fact_orders', TRUE, 10, 11)
                """
            )


class TestFactTableIdempotency:
    """PLAN.md: 'Replaying an event cannot increase its financial effect.'"""

    def test_duplicate_idempotency_key_is_rejected(self, conn: Any) -> None:
        statement = """
            INSERT INTO analytics.fact_orders
                (order_id, customer_id, order_timestamp, order_date, currency,
                 status, line_count, gross_amount, schema_version, idempotency_key)
            VALUES (%s, 'cus-1', %s, %s, 'USD', 'placed', 1, %s, 2, %s)
        """
        key = "c" * 64
        conn.execute(statement, ("ord-1", NOW, NOW.date(), Decimal("10.00"), key))
        with pytest.raises(psycopg.errors.UniqueViolation):
            conn.execute(statement, ("ord-2", NOW, NOW.date(), Decimal("10.00"), key))

    def test_on_conflict_do_nothing_makes_replay_a_noop(self, conn: Any) -> None:
        """This is the mechanism, not just the guard rail."""
        statement = """
            INSERT INTO analytics.fact_orders
                (order_id, customer_id, order_timestamp, order_date, currency,
                 status, line_count, gross_amount, schema_version, idempotency_key)
            VALUES (%s, 'cus-1', %s, %s, 'USD', 'placed', 1, %s, 2, %s)
            ON CONFLICT (idempotency_key) DO NOTHING
        """
        key = "d" * 64
        for _ in range(5):
            conn.execute(statement, ("ord-9", NOW, NOW.date(), Decimal("25.00"), key))

        total = conn.execute("SELECT sum(gross_amount) FROM analytics.fact_orders").fetchone()[0]
        count = conn.execute("SELECT count(*) FROM analytics.fact_orders").fetchone()[0]
        assert count == 1
        assert total == Decimal("25.00")


class TestProcessingBatchInvariants:
    def test_committed_batch_must_account_for_every_record(self, conn: Any) -> None:
        with pytest.raises(psycopg.errors.CheckViolation, match="accounts_for_records"):
            conn.execute(
                """
                INSERT INTO datatrust.processing_batches
                    (batch_id, consumer_group, topic, status, record_count,
                     accepted_count, quarantined_count, duplicate_count, committed_at)
                VALUES (%s, 'g1', 't1', 'COMMITTED', 10, 4, 1, 1, %s)
                """,
                (uuid.uuid4(), NOW),
            )

    def test_balanced_committed_batch_is_allowed(self, conn: Any) -> None:
        conn.execute(
            """
            INSERT INTO datatrust.processing_batches
                (batch_id, consumer_group, topic, status, record_count,
                 accepted_count, quarantined_count, duplicate_count, committed_at)
            VALUES (%s, 'g1', 't1', 'COMMITTED', 10, 8, 1, 1, %s)
            """,
            (uuid.uuid4(), NOW),
        )
