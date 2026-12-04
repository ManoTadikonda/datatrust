"""Runs configured checks and reports what they found.

The engine's job is narrow on purpose: resolve configuration against check
implementations, run the enabled ones, and hand back results. It does not
create incidents, decide severity, or trigger recovery — that is the incident
manager's work, and keeping them apart is what lets checks be tested without
a database.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from datatrust.logging import get_logger
from datatrust.quality.base import CheckContext, CheckResult
from datatrust.quality.checks import BaseCheck, build_registry
from datatrust.quality.config import CheckConfig, ConfigError, QualityConfig, load_config

logger = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class EvaluationReport:
    """Everything a single evaluation produced."""

    dataset: str
    results: tuple[CheckResult, ...]

    @property
    def failures(self) -> tuple[CheckResult, ...]:
        return tuple(result for result in self.results if not result.passed)

    @property
    def passed(self) -> bool:
        return not self.failures

    @property
    def rows_scanned(self) -> int:
        return max((result.rows_scanned for result in self.results), default=0)

    def result_for(self, check_id: str) -> CheckResult | None:
        for result in self.results:
            if result.check_id == check_id:
                return result
        return None


class QualityEngine:
    """Evaluates a dataset against the configured checks."""

    def __init__(
        self,
        config: QualityConfig | None = None,
        *,
        config_path: Path | str | None = None,
        checks: dict[str, BaseCheck] | None = None,
    ) -> None:
        self._config = config or load_config(config_path)
        self._checks = checks or build_registry()
        self._validate_coverage()

    def _validate_coverage(self) -> None:
        """Every enabled check in config must have an implementation.

        A configured check with no code silently does nothing, which looks
        identical to a check that always passes — the worst possible failure
        mode for a data quality system.
        """
        missing = [
            entry.check_id for entry in self._config.enabled if entry.check_id not in self._checks
        ]
        if missing:
            msg = (
                f"configured checks have no implementation: {sorted(missing)}. "
                f"Available: {sorted(self._checks)}"
            )
            raise ConfigError(msg)

    @property
    def config(self) -> QualityConfig:
        return self._config

    def configured(self, check_id: str) -> CheckConfig:
        return self._config.by_id(check_id)

    def evaluate(
        self,
        context: CheckContext,
        *,
        only: list[str] | None = None,
    ) -> EvaluationReport:
        """Run the enabled checks against ``context``."""
        results: list[CheckResult] = []

        for entry in self._config.enabled:
            if only is not None and entry.check_id not in only:
                continue
            check = self._checks[entry.check_id]
            # Each check sees its own configured thresholds, nothing else.
            scoped = CheckContext(
                dataset=context.dataset,
                rows=context.rows,
                partition_key=context.partition_key,
                config=entry.config,
                reference=context.reference,
            )
            result = check.run(scoped)
            results.append(result)

            if not result.passed:
                logger.warning(
                    "quality_check_failed",
                    check_id=result.check_id,
                    dataset=result.dataset,
                    rows_scanned=result.rows_scanned,
                    rows_failed=result.rows_failed,
                    category=result.failure_category.value,
                    severity=entry.severity.value,
                )

        return EvaluationReport(dataset=context.dataset, results=tuple(results))
