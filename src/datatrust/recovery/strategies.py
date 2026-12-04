"""The repairs DataTrust is willing to perform automatically.

Every strategy obeys the same three rules:

* **Idempotent.** Running it twice produces the same state as running it once.
  Recovery itself can fail partway and be retried, so a repair that is only
  safe once is not safe at all.
* **Never invents source data.** A strategy may re-derive rows from immutable
  raw evidence; it may not fabricate rows that evidence does not support. A
  repair that silently manufactures plausible data is worse than no repair.
* **Bounded.** No strategy loops. Retry limits live in policy, and the engine
  enforces them.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Protocol, runtime_checkable

from datatrust.errors import RecoveryNotEligibleError
from datatrust.logging import get_logger
from datatrust.recovery.models import RecoveryOutcome, RecoveryStrategyName

logger = get_logger(__name__)


@runtime_checkable
class RecoverySource(Protocol):
    """Read access to the trusted evidence a repair rebuilds from."""

    def raw_events_for(self, *, dataset: str, partitions: Sequence[str]) -> list[dict[str, Any]]:
        """Immutable raw events covering the affected scope."""
        ...

    def curated_rows_for(self, *, dataset: str, partitions: Sequence[str]) -> list[dict[str, Any]]:
        """Current contents of the curated dataset being repaired."""
        ...

    def replace_curated(
        self, *, dataset: str, partitions: Sequence[str], rows: Sequence[dict[str, Any]]
    ) -> int:
        """Atomically replace a partition's curated rows. Returns rows written."""
        ...


@runtime_checkable
class RecoveryStrategy(Protocol):
    name: RecoveryStrategyName

    def execute(
        self,
        outcome: RecoveryOutcome,
        *,
        dataset: str,
        partitions: Sequence[str],
        source: RecoverySource,
    ) -> RecoveryOutcome: ...


def _key(row: dict[str, Any]) -> str:
    return str(row.get("idempotency_key"))


class DeduplicateStrategy:
    """Collapse repeated rows onto their idempotency key.

    Usually a no-op: the unique constraint absorbs duplicates at write time,
    so this exists for curated datasets rebuilt outside that constraint. The
    *first* occurrence wins, never the last — raw evidence is immutable, so a
    later copy carries no more authority than the original.
    """

    name = RecoveryStrategyName.DEDUPLICATE

    def execute(
        self,
        outcome: RecoveryOutcome,
        *,
        dataset: str,
        partitions: Sequence[str],
        source: RecoverySource,
    ) -> RecoveryOutcome:
        rows = source.curated_rows_for(dataset=dataset, partitions=partitions)
        seen: set[str] = set()
        deduplicated: list[dict[str, Any]] = []
        for row in rows:
            key = _key(row)
            if key in seen:
                outcome.duplicates_prevented += 1
                continue
            seen.add(key)
            deduplicated.append(row)

        if outcome.duplicates_prevented:
            written = source.replace_curated(
                dataset=dataset, partitions=partitions, rows=deduplicated
            )
            outcome.records_repaired = written
        else:
            outcome.records_skipped = len(rows)
        outcome.records_replayed = len(rows)
        return outcome


class RebuildPartitionStrategy:
    """Recompute a curated partition from immutable raw evidence.

    Safe precisely because ``raw_events`` cannot be mutated: the inputs are
    identical every time, so rebuilding twice yields the same partition. This
    is the repair for downstream corruption and for late data that arrived
    after its aggregate was published.
    """

    name = RecoveryStrategyName.REBUILD_PARTITION

    def execute(
        self,
        outcome: RecoveryOutcome,
        *,
        dataset: str,
        partitions: Sequence[str],
        source: RecoverySource,
    ) -> RecoveryOutcome:
        evidence = source.raw_events_for(dataset=dataset, partitions=partitions)
        if not evidence:
            # No evidence means no basis for a rebuild. Writing an empty
            # partition here would delete real data and call it a repair.
            msg = (
                f"no raw evidence for {dataset} partitions {list(partitions)}; "
                "refusing to rebuild from nothing"
            )
            raise RecoveryNotEligibleError(msg)

        seen: set[str] = set()
        rebuilt: list[dict[str, Any]] = []
        for row in evidence:
            key = _key(row)
            if key in seen:
                outcome.duplicates_prevented += 1
                continue
            seen.add(key)
            rebuilt.append(row)

        written = source.replace_curated(dataset=dataset, partitions=partitions, rows=rebuilt)
        outcome.records_replayed = len(evidence)
        outcome.records_repaired = written
        return outcome


class ReplayBatchStrategy:
    """Re-apply a recorded range of raw events.

    Relies on the same idempotent write path ingestion uses, so a replay that
    overlaps already-applied events adds nothing. The duplicates it reports
    are the proof of that, not a problem.
    """

    name = RecoveryStrategyName.REPLAY_BATCH

    def execute(
        self,
        outcome: RecoveryOutcome,
        *,
        dataset: str,
        partitions: Sequence[str],
        source: RecoverySource,
    ) -> RecoveryOutcome:
        evidence = source.raw_events_for(dataset=dataset, partitions=partitions)
        existing = {
            _key(row) for row in source.curated_rows_for(dataset=dataset, partitions=partitions)
        }

        fresh = [row for row in evidence if _key(row) not in existing]
        outcome.records_replayed = len(evidence)
        outcome.duplicates_prevented = len(evidence) - len(fresh)

        if not fresh:
            outcome.records_skipped = len(evidence)
            return outcome

        current = source.curated_rows_for(dataset=dataset, partitions=partitions)
        written = source.replace_curated(
            dataset=dataset, partitions=partitions, rows=[*current, *fresh]
        )
        outcome.records_repaired = len(fresh)
        logger.info(
            "replay_applied",
            dataset=dataset,
            replayed=outcome.records_replayed,
            applied=outcome.records_repaired,
            duplicates_prevented=outcome.duplicates_prevented,
            partition_rows=written,
        )
        return outcome


class RetryStrategy:
    """Re-run a transiently failed step without changing any data.

    Deliberately inert: it exists so a transient failure has a named, audited
    recovery path, and so the attempt counter bounds it. Any repair that
    actually moves data uses one of the other strategies.
    """

    name = RecoveryStrategyName.RETRY

    def execute(
        self,
        outcome: RecoveryOutcome,
        *,
        dataset: str,
        partitions: Sequence[str],
        source: RecoverySource,
    ) -> RecoveryOutcome:
        rows = source.curated_rows_for(dataset=dataset, partitions=partitions)
        outcome.records_skipped = len(rows)
        return outcome


STRATEGIES: dict[RecoveryStrategyName, RecoveryStrategy] = {
    RecoveryStrategyName.DEDUPLICATE: DeduplicateStrategy(),
    RecoveryStrategyName.REBUILD_PARTITION: RebuildPartitionStrategy(),
    RecoveryStrategyName.REPLAY_BATCH: ReplayBatchStrategy(),
    RecoveryStrategyName.RETRY: RetryStrategy(),
}


def strategy_for(name: str | RecoveryStrategyName) -> RecoveryStrategy:
    """Look up a strategy, failing loudly on an unknown name."""
    try:
        return STRATEGIES[RecoveryStrategyName(name)]
    except ValueError as exc:
        known = ", ".join(item.value for item in RecoveryStrategyName)
        msg = f"unknown recovery strategy {name!r}; known strategies: {known}"
        raise RecoveryNotEligibleError(msg) from exc
