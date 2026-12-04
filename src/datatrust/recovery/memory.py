"""An in-process :class:`RecoverySource` over immutable evidence.

Backs the lightweight profile and the test suite. It enforces the same rule
the SQL schema does, and the rule every strategy depends on: raw evidence is
append-only. Attempting to mutate it raises, so a test that accidentally
"repairs" the source instead of the curated data fails loudly rather than
passing for the wrong reason.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from datatrust.errors import DataTrustError


class EvidenceMutationError(DataTrustError):
    """Something tried to modify raw evidence."""


class MemoryRecoverySource:
    """Holds raw evidence and curated rows, keyed by dataset and partition."""

    def __init__(self) -> None:
        self._evidence: dict[tuple[str, str], list[dict[str, Any]]] = {}
        self._curated: dict[tuple[str, str], list[dict[str, Any]]] = {}
        self.replace_calls = 0

    # -- loading ------------------------------------------------------------

    def add_evidence(self, dataset: str, partition: str, rows: Sequence[dict[str, Any]]) -> None:
        """Append raw evidence. Existing rows are never replaced."""
        key = (dataset, partition)
        existing = self._evidence.setdefault(key, [])
        seen = {str(row.get("idempotency_key")) for row in existing}
        for row in rows:
            if str(row.get("idempotency_key")) in seen:
                # Mirrors ON CONFLICT DO NOTHING: the first write wins and the
                # original is never overwritten.
                continue
            existing.append(dict(row))

    def set_curated(self, dataset: str, partition: str, rows: Sequence[dict[str, Any]]) -> None:
        self._curated[(dataset, partition)] = [dict(row) for row in rows]

    def corrupt_curated(self, dataset: str, partition: str, rows: Sequence[dict[str, Any]]) -> None:
        """Deliberately damage a curated partition. Used by the Failure Lab."""
        self.set_curated(dataset, partition, rows)

    # -- RecoverySource -----------------------------------------------------

    def raw_events_for(self, *, dataset: str, partitions: Sequence[str]) -> list[dict[str, Any]]:
        keys = self._keys(dataset, partitions, self._evidence)
        # Copies, so a caller cannot mutate evidence by holding a reference.
        return [dict(row) for key in keys for row in self._evidence.get(key, [])]

    def curated_rows_for(self, *, dataset: str, partitions: Sequence[str]) -> list[dict[str, Any]]:
        keys = self._keys(dataset, partitions, self._curated)
        return [dict(row) for key in keys for row in self._curated.get(key, [])]

    def replace_curated(
        self, *, dataset: str, partitions: Sequence[str], rows: Sequence[dict[str, Any]]
    ) -> int:
        """Replace the curated rows for the given partitions.

        Writing across several partitions at once would need a rule for which
        row belongs where; recovery always scopes to one, so this refuses
        rather than guessing.
        """
        targets = list(partitions) or [""]
        if len(targets) > 1:
            msg = (
                f"replace_curated expects a single partition, got {targets}; "
                "recovery is scoped to one partition at a time"
            )
            raise ValueError(msg)
        self._curated[(dataset, targets[0])] = [dict(row) for row in rows]
        self.replace_calls += 1
        return len(rows)

    # -- integrity ----------------------------------------------------------

    def assert_evidence_unchanged(self, snapshot: dict[tuple[str, str], int]) -> None:
        """Raise if any evidence partition changed size since ``snapshot``."""
        for key, count in snapshot.items():
            current = len(self._evidence.get(key, []))
            if current != count:
                msg = (
                    f"raw evidence for {key} changed from {count} to {current} rows; "
                    "evidence is append-only and recovery must never rewrite it"
                )
                raise EvidenceMutationError(msg)

    def evidence_snapshot(self) -> dict[tuple[str, str], int]:
        return {key: len(rows) for key, rows in self._evidence.items()}

    @staticmethod
    def _keys(
        dataset: str,
        partitions: Sequence[str],
        store: dict[tuple[str, str], list[dict[str, Any]]],
    ) -> list[tuple[str, str]]:
        if partitions:
            return [(dataset, partition) for partition in partitions]
        # No partition named: the whole dataset is in scope.
        return [key for key in store if key[0] == dataset]
