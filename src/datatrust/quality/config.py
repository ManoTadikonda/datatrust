"""Loading and validating the quality check configuration.

Thresholds live in ``configs/quality_checks.yml`` rather than in code, because
the spec requires checks to be configurable and because tuning a threshold
should not need a release.

Validation is strict: a config naming an unknown failure category or severity
would otherwise fail at insert time, in production, on the unhappy path.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from datatrust.enums import FailureCategory, Severity
from datatrust.errors import DataTrustError

DEFAULT_CONFIG_PATH = Path("configs/quality_checks.yml")


class ConfigError(DataTrustError):
    """The quality configuration is malformed or references unknown values."""


@dataclass(frozen=True, slots=True)
class CheckConfig:
    """Configuration for one check."""

    check_id: str
    description: str
    failure_category: FailureCategory
    severity: Severity = Severity.MEDIUM
    enabled: bool = True
    config: dict[str, Any] = field(default_factory=dict)

    @property
    def recovery_eligible(self) -> bool | None:
        """Whether policy permits repairing this automatically.

        ``None`` means "not stated", which the incident manager treats as
        "decide at triage" rather than as permission.
        """
        value = self.config.get("recovery_eligible")
        return bool(value) if value is not None else None

    @property
    def recovery_strategy(self) -> str | None:
        strategy = self.config.get("recovery_strategy")
        return str(strategy) if strategy else None


@dataclass(frozen=True, slots=True)
class QualityConfig:
    """The whole configuration file."""

    version: int
    checks: tuple[CheckConfig, ...]

    def by_id(self, check_id: str) -> CheckConfig:
        for check in self.checks:
            if check.check_id == check_id:
                return check
        msg = f"no configuration for check {check_id!r}"
        raise ConfigError(msg)

    @property
    def enabled(self) -> tuple[CheckConfig, ...]:
        return tuple(check for check in self.checks if check.enabled)

    def __len__(self) -> int:
        return len(self.checks)


def load_config(path: Path | str | None = None) -> QualityConfig:
    """Read and validate the configuration file."""
    try:
        import yaml
    except ImportError as exc:  # pragma: no cover - pyyaml is a declared dependency
        msg = "pyyaml is required to load the quality configuration"
        raise ConfigError(msg) from exc

    config_path = Path(path) if path else DEFAULT_CONFIG_PATH
    if not config_path.is_file():
        msg = f"quality configuration not found at {config_path}"
        raise ConfigError(msg)

    document = yaml.safe_load(config_path.read_text())
    return parse_config(document, source=str(config_path))


def parse_config(document: Any, *, source: str = "<memory>") -> QualityConfig:
    """Validate a parsed document into a :class:`QualityConfig`."""
    if not isinstance(document, dict):
        msg = f"{source}: expected a mapping at the top level"
        raise ConfigError(msg)

    version = document.get("version")
    if version != 1:
        msg = f"{source}: unsupported config version {version!r}; expected 1"
        raise ConfigError(msg)

    raw_checks = document.get("checks")
    if not isinstance(raw_checks, list) or not raw_checks:
        msg = f"{source}: 'checks' must be a non-empty list"
        raise ConfigError(msg)

    seen: set[str] = set()
    checks: list[CheckConfig] = []
    for index, entry in enumerate(raw_checks):
        checks.append(_parse_check(entry, index=index, source=source, seen=seen))
    return QualityConfig(version=version, checks=tuple(checks))


def _parse_check(entry: Any, *, index: int, source: str, seen: set[str]) -> CheckConfig:
    where = f"{source}: checks[{index}]"
    if not isinstance(entry, dict):
        msg = f"{where}: expected a mapping"
        raise ConfigError(msg)

    check_id = entry.get("check_id")
    if not isinstance(check_id, str) or not check_id:
        msg = f"{where}: 'check_id' is required"
        raise ConfigError(msg)
    if check_id in seen:
        msg = f"{where}: duplicate check_id {check_id!r}"
        raise ConfigError(msg)
    seen.add(check_id)

    description = entry.get("description")
    if not isinstance(description, str) or not description.strip():
        msg = f"{where}: 'description' is required"
        raise ConfigError(msg)

    try:
        category = FailureCategory(entry["failure_category"])
    except KeyError as exc:
        msg = f"{where}: 'failure_category' is required"
        raise ConfigError(msg) from exc
    except ValueError as exc:
        known = ", ".join(sorted(item.value for item in FailureCategory))
        msg = f"{where}: unknown failure_category {entry['failure_category']!r}; known: {known}"
        raise ConfigError(msg) from exc

    try:
        severity = Severity(entry.get("severity", Severity.MEDIUM.value))
    except ValueError as exc:
        known = ", ".join(item.value for item in Severity)
        msg = f"{where}: unknown severity {entry.get('severity')!r}; known: {known}"
        raise ConfigError(msg) from exc

    settings = entry.get("config", {})
    if not isinstance(settings, dict):
        msg = f"{where}: 'config' must be a mapping"
        raise ConfigError(msg)

    return CheckConfig(
        check_id=check_id,
        description=description,
        failure_category=category,
        severity=severity,
        enabled=bool(entry.get("enabled", True)),
        config=settings,
    )
