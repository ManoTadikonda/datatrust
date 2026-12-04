"""Guards against build breakage that only shows up on a fresh checkout.

The CI image build failed once because the Dockerfile copied `configs/`,
which existed locally but held no tracked files — git does not track empty
directories, so the path was simply absent when CI cloned the repo. These
tests catch that class of problem without needing Docker.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]
DOCKERFILE = ROOT / "Dockerfile"

pytestmark = pytest.mark.unit

COPY_LINE = re.compile(r"^COPY\s+(?:--\S+\s+)*(?P<sources>.+?)\s+\S+\s*$", re.MULTILINE)


def _tracked_paths() -> set[str]:
    result = subprocess.run(
        ["git", "ls-files"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    return set(result.stdout.split())


def _copy_sources() -> list[str]:
    sources: list[str] = []
    for match in COPY_LINE.finditer(DOCKERFILE.read_text()):
        sources.extend(match.group("sources").split())
    return sources


def test_dockerfile_exists() -> None:
    assert DOCKERFILE.is_file()


def test_every_dockerfile_copy_source_is_tracked() -> None:
    """A COPY source with no tracked files does not exist on a clean clone."""
    tracked = _tracked_paths()
    missing: list[str] = []

    for source in _copy_sources():
        if source == "./":
            continue
        cleaned = source.rstrip("/")
        if cleaned in tracked:
            continue
        prefix = f"{cleaned}/"
        if any(path.startswith(prefix) for path in tracked):
            continue
        missing.append(source)

    assert not missing, f"Dockerfile COPYs paths git does not track: {missing}"


def test_quality_check_config_matches_the_sql_enum() -> None:
    """Config referencing a category the enum lacks would fail at insert time."""
    yaml = pytest.importorskip("yaml")

    config = yaml.safe_load((ROOT / "configs" / "quality_checks.yml").read_text())
    configured = {check["failure_category"] for check in config["checks"]}

    migration = (ROOT / "sql" / "migrations" / "002_incidents.sql").read_text()
    core = (ROOT / "sql" / "migrations" / "001_core.sql").read_text()
    enum_block = re.search(
        r"CREATE TYPE datatrust\.failure_category AS ENUM\s*\((.*?)\);",
        core + migration,
        re.DOTALL,
    )
    assert enum_block, "failure_category enum not found"
    allowed = set(re.findall(r"'(\w+)'", enum_block.group(1)))

    unknown = configured - allowed
    assert not unknown, f"config uses categories absent from the enum: {sorted(unknown)}"


def test_quality_check_ids_are_unique() -> None:
    yaml = pytest.importorskip("yaml")
    config = yaml.safe_load((ROOT / "configs" / "quality_checks.yml").read_text())
    ids = [check["check_id"] for check in config["checks"]]
    assert len(ids) == len(set(ids))


def test_money_never_auto_repairs() -> None:
    """Engineering quality bar: no unsafe automatic financial corrections."""
    yaml = pytest.importorskip("yaml")
    config = yaml.safe_load((ROOT / "configs" / "quality_checks.yml").read_text())
    by_id = {check["check_id"]: check for check in config["checks"]}

    for check_id in ("financial_reconciliation", "schema_incompatible"):
        assert by_id[check_id]["config"]["recovery_eligible"] is False, (
            f"{check_id} must not be auto-recoverable"
        )
