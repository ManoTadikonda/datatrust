#!/usr/bin/env python3
"""Apply (or statically check) the SQL migrations.

Compose mounts `sql/migrations` into Postgres's init directory, so a *fresh*
volume applies them automatically. This script exists for the other cases:
re-applying against an existing database, running them from CI, and checking
that they parse on a machine with no server at all.

Each migration runs inside a single transaction. A migration that fails
halfway leaves the database untouched rather than half-migrated.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS_DIR = REPO_ROOT / "sql" / "migrations"

if str(REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "src"))


def discover() -> list[Path]:
    """Migrations in filename order, which is also execution order."""
    paths = sorted(MIGRATIONS_DIR.glob("*.sql"))
    if not paths:
        msg = f"no migrations found in {MIGRATIONS_DIR}"
        raise SystemExit(msg)
    return paths


def check_only(paths: list[Path]) -> int:
    """Parse every migration using the real PostgreSQL grammar.

    Catches syntax errors without needing a running server. It cannot confirm
    semantics: whether a trigger fires, or a CHECK rejects what it should.
    """
    try:
        import pglast
    except ImportError:
        print("pglast is not installed; run: uv pip install pglast", file=sys.stderr)
        return 2

    failures = 0
    for path in paths:
        sql = path.read_text()
        try:
            statements = pglast.parse_sql(sql)
        except pglast.parser.ParseError as exc:
            line = sql[: exc.location].count("\n") + 1 if exc.location else "?"
            print(f"FAIL {path.name}: line {line}: {exc}", file=sys.stderr)
            failures += 1
            continue
        print(f"OK   {path.name}: {len(statements)} statements")

    if failures:
        print(f"\n{failures} migration(s) failed to parse", file=sys.stderr)
        return 1
    print(f"\n{len(paths)} migration(s) parsed cleanly")
    return 0


def apply(paths: list[Path]) -> int:
    """Run each migration against the configured database."""
    try:
        import psycopg
    except ImportError:
        print("psycopg is not installed; run: uv pip install 'psycopg[binary]'", file=sys.stderr)
        return 2

    from datatrust.config import get_settings

    settings = get_settings()
    print(f"applying {len(paths)} migration(s) to {settings.pg_host}:{settings.pg_port}")

    try:
        connection = psycopg.connect(settings.pg_dsn, connect_timeout=10)
    except psycopg.OperationalError as exc:
        print(f"could not connect: {exc}", file=sys.stderr)
        print("is the stack up? try: make up", file=sys.stderr)
        return 3

    with connection:
        for path in paths:
            # One transaction per migration: a failure rolls that file back
            # whole rather than leaving the schema half-built.
            try:
                with connection.transaction(), connection.cursor() as cursor:
                    cursor.execute(path.read_text())  # type: ignore[arg-type]
            except psycopg.Error as exc:
                print(f"FAIL {path.name}: {exc}", file=sys.stderr)
                return 1
            print(f"OK   {path.name}")

    print("\nall migrations applied")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check-only",
        action="store_true",
        help="parse the migrations without connecting to a database",
    )
    args = parser.parse_args()

    paths = discover()
    return check_only(paths) if args.check_only else apply(paths)


if __name__ == "__main__":
    raise SystemExit(main())
