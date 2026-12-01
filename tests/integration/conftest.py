"""Fixtures for tests that need a real PostgreSQL.

Skipped automatically when no server is reachable, so `pytest` stays green on
a laptop with nothing running. CI always has one, so these do run there.
"""

from __future__ import annotations

import os
from collections.abc import Iterator

import pytest

psycopg = pytest.importorskip("psycopg", reason="psycopg is required for integration tests")


def _dsn() -> str:
    return os.environ.get(
        "DATATRUST_TEST_DSN",
        "postgresql://datatrust:change-me-locally@localhost:5432/datatrust",
    )


@pytest.fixture(scope="session")
def dsn() -> str:
    dsn = _dsn()
    try:
        with psycopg.connect(dsn, connect_timeout=5):
            pass
    except psycopg.OperationalError as exc:
        pytest.skip(f"no PostgreSQL at {dsn.rsplit('@', 1)[-1]}: {exc}")
    return dsn


@pytest.fixture(scope="session")
def migrated(dsn: str) -> str:
    """Apply the migrations once for the whole session."""
    from pathlib import Path

    root = Path(__file__).parents[2]
    with psycopg.connect(dsn) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT to_regclass('datatrust.raw_events') IS NOT NULL")
            row = cursor.fetchone()
            already = bool(row and row[0])
        if not already:
            for path in sorted((root / "sql" / "migrations").glob("*.sql")):
                with connection.transaction(), connection.cursor() as cursor:
                    cursor.execute(path.read_text())
    return dsn


@pytest.fixture
def conn(migrated: str) -> Iterator[psycopg.Connection]:
    """A connection whose work is rolled back after each test."""
    connection = psycopg.connect(migrated)
    try:
        # Everything happens inside a transaction we abort, so tests never
        # leak rows into each other.
        transaction = connection.transaction(force_rollback=True)
        with transaction:
            yield connection
    finally:
        connection.close()
