"""Enforces the layering rule from PLAN.md.

> Domain logic (`contracts`, `quality`, `incidents`, `recovery`, `lineage`)
> must not import infrastructure (`psycopg`, `confluent_kafka`, `pyspark`,
> `streamlit`).

Stated as a rule in a design document, this decays the first time someone is
in a hurry. Stated as a test, it does not.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

SRC = Path(__file__).parents[2] / "src" / "datatrust"

#: Packages that must stay free of infrastructure imports.
DOMAIN_PACKAGES = ("contracts", "quality", "incidents", "recovery", "lineage", "simulation")

#: Third-party infrastructure that domain code may not reach for.
INFRASTRUCTURE = ("psycopg", "confluent_kafka", "pyspark", "streamlit", "plotly", "airflow")

pytestmark = pytest.mark.unit


def _module_imports(path: Path) -> set[str]:
    """Top-level module names imported by a file, including inside functions."""
    tree = ast.parse(path.read_text(), filename=str(path))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            found.add(node.module.split(".")[0])
    return found


def _domain_files() -> list[Path]:
    files: list[Path] = []
    for package in DOMAIN_PACKAGES:
        files.extend((SRC / package).rglob("*.py"))
    return files


def test_domain_packages_exist() -> None:
    """Guards against the rule silently covering nothing as packages are added."""
    present = [p for p in DOMAIN_PACKAGES if (SRC / p).is_dir()]
    assert present, "no domain packages found; the layering rule would be vacuous"


@pytest.mark.parametrize("package", DOMAIN_PACKAGES)
def test_domain_package_imports_no_infrastructure(package: str) -> None:
    directory = SRC / package
    if not directory.is_dir():
        pytest.skip(f"{package} not implemented yet")

    offenders: list[str] = []
    for path in directory.rglob("*.py"):
        for imported in _module_imports(path) & set(INFRASTRUCTURE):
            offenders.append(f"{path.relative_to(SRC)} imports {imported}")

    assert not offenders, "domain code reached for infrastructure: " + "; ".join(offenders)


def test_the_check_would_actually_catch_a_violation() -> None:
    """A layering test that cannot fail is worse than none."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        offender = Path(tmp) / "bad.py"
        offender.write_text("import psycopg\n")
        assert "psycopg" in _module_imports(offender)


def test_pipeline_does_not_import_a_concrete_repository() -> None:
    """The ingestion loop depends on the Repository protocol, not Postgres.

    This is what lets the loop be tested exhaustively in-process and lets the
    lightweight profile swap in a different store.
    """
    source = (SRC / "ingestion" / "pipeline.py").read_text()
    assert "from datatrust.storage.protocol import Repository" in source
    assert "PostgresRepository" not in source


def test_contracts_do_not_import_the_broker() -> None:
    """Contracts describe data, not how it is transported."""
    for path in (SRC / "contracts").rglob("*.py"):
        assert "ingestion" not in _module_imports(path)
