"""Static validation of the SQL migrations.

This does not replace running them against a real PostgreSQL — it cannot
confirm that a trigger fires or that a CHECK constraint rejects what it
should. What it does catch, without needing a server, is the whole class of
"the migration does not even parse", which is otherwise only discovered when
someone tries to start the stack.

Parsing uses libpg_query, the actual PostgreSQL grammar, not a regex.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

pglast = pytest.importorskip("pglast", reason="pglast provides the PostgreSQL grammar")

MIGRATIONS = sorted((Path(__file__).parents[2] / "sql" / "migrations").glob("*.sql"))

PLPGSQL_FUNCTION = re.compile(
    r"CREATE OR REPLACE FUNCTION.*?\$\$.*?\$\$\s*LANGUAGE plpgsql;",
    re.DOTALL | re.IGNORECASE,
)

pytestmark = pytest.mark.unit


def test_migrations_exist() -> None:
    assert MIGRATIONS, "no migrations found"


@pytest.mark.parametrize("path", MIGRATIONS, ids=lambda p: p.name)
def test_migration_parses(path: Path) -> None:
    """Every statement must parse against the PostgreSQL grammar."""
    statements = pglast.parse_sql(path.read_text())
    assert statements, f"{path.name} parsed to nothing"


@pytest.mark.parametrize("path", MIGRATIONS, ids=lambda p: p.name)
def test_plpgsql_bodies_parse(path: Path) -> None:
    """Dollar-quoted bodies are opaque to the outer grammar, so parse them too.

    Without this, a syntax error inside a trigger function would sail through
    the statement-level check and only surface at CREATE FUNCTION time.
    """
    for match in PLPGSQL_FUNCTION.finditer(path.read_text()):
        parsed = pglast.parse_plpgsql(match.group(0))
        assert parsed, "plpgsql body parsed to nothing"


@pytest.mark.parametrize("path", MIGRATIONS, ids=lambda p: p.name)
def test_migration_is_ordered_and_named(path: Path) -> None:
    """Filenames drive execution order in the Postgres init directory."""
    assert re.fullmatch(r"\d{3}_[a-z0-9_]+\.sql", path.name), path.name


def test_every_fact_table_has_an_idempotency_constraint() -> None:
    """At-least-once delivery is only safe because of these constraints.

    A fact table added later without one would silently reintroduce
    double-counting on replay, so this asserts the rule rather than trusting
    the next person to remember it.
    """
    sql = (MIGRATIONS[-1]).read_text()
    fact_tables = set(re.findall(r"CREATE TABLE analytics\.(fact_\w+)", sql))
    assert fact_tables, "no fact tables found"

    # fact_order_lines is keyed by (order_id, line_number) and inherits
    # idempotency from its parent order via ON DELETE CASCADE.
    exempt = {"fact_order_lines"}
    for table in fact_tables - exempt:
        pattern = rf"{table}_idempotency_uniq UNIQUE \(idempotency_key\)"
        assert re.search(pattern, sql), f"{table} lacks a unique idempotency_key"


def test_raw_events_is_protected_against_mutation() -> None:
    """Immutable raw evidence is a correctness claim; it needs a trigger."""
    sql = MIGRATIONS[0].read_text()
    assert "raw_events_append_only" in sql
    assert re.search(r"BEFORE UPDATE OR DELETE ON datatrust\.raw_events", sql)


def test_resolved_incidents_require_verification() -> None:
    """The invariant that keeps the dashboard honest."""
    sql = MIGRATIONS[1].read_text()
    assert "incidents_resolved_requires_verification" in sql
    assert re.search(r"state <> 'RESOLVED' OR verification_passed IS TRUE", sql), (
        "the constraint body changed; verify it still enforces the invariant"
    )
