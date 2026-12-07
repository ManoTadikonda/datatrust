"""Trust status, derived from open incidents and propagated downstream.

Trust is computed, never set by hand. The dashboard reads it rather than
deciding it, so what an operator sees comes from system state instead of from
presentation code — which is the difference between a dashboard and a picture
of a dashboard.

Doubt propagates but attenuates. A dataset with its own critical incident is
``UNTRUSTED``; a dataset merely *derived* from one is ``DEGRADED``. Marking
the whole warehouse untrusted because one partition broke would be accurate
in the strictest sense and useless in practice, because everything would be
red all the time and nobody would look.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime

from datatrust.enums import Severity, TrustStatus
from datatrust.incidents.models import Incident
from datatrust.incidents.state import IncidentState
from datatrust.lineage.graph import LineageGraph

#: Severities that make a dataset's own data untrustworthy outright.
BLOCKING_SEVERITIES: frozenset[Severity] = frozenset({Severity.HIGH, Severity.CRITICAL})

#: Severity ordering, lowest first. Defined once so "worst" means the same
#: thing everywhere trust is computed.
SEVERITY_ORDER: tuple[Severity, ...] = (
    Severity.LOW,
    Severity.MEDIUM,
    Severity.HIGH,
    Severity.CRITICAL,
)


def worst_of(severities: Iterable[Severity | None]) -> Severity | None:
    """The highest severity present, or ``None`` when there is none."""
    present = [severity for severity in severities if severity is not None]
    if not present:
        return None
    return max(present, key=SEVERITY_ORDER.index)


@dataclass(frozen=True, slots=True)
class DatasetTrust:
    """What is currently believed about one dataset."""

    dataset: str
    status: TrustStatus
    open_incidents: int = 0
    direct_incidents: int = 0
    inherited_from: tuple[str, ...] = ()
    worst_severity: Severity | None = None
    last_incident_id: str | None = None
    evaluated_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    @property
    def is_trusted(self) -> bool:
        return self.status is TrustStatus.TRUSTED

    def explain(self) -> str:
        """A sentence an operator can act on."""
        if self.status is TrustStatus.TRUSTED:
            return "No open incidents affect this dataset."
        if self.direct_incidents:
            severity = self.worst_severity.value if self.worst_severity else "unknown"
            return (
                f"{self.direct_incidents} open incident(s) on this dataset, "
                f"worst severity {severity}."
            )
        upstream = ", ".join(self.inherited_from)
        return f"Derived from {upstream}, which has an open incident."


def _status_for_direct(incidents: Sequence[Incident]) -> tuple[TrustStatus, Severity | None]:
    """Status implied by incidents on the dataset itself."""
    if not incidents:
        return TrustStatus.TRUSTED, None

    worst = worst_of(incident.severity for incident in incidents)

    # A repair that was attempted and failed is the worst case: the data is
    # wrong and nobody is working on it any more. It outranks everything else.
    if any(incident.state is IncidentState.FAILED for incident in incidents):
        return TrustStatus.UNTRUSTED, worst

    # A repair in flight is its own state: the data is not to be trusted yet,
    # but it is being actively fixed, which an operator reads differently from
    # "broken and nobody is on it".
    if any(
        incident.state in {IncidentState.RECOVERING, IncidentState.VERIFYING}
        for incident in incidents
    ):
        return TrustStatus.REBUILDING, worst

    if worst in BLOCKING_SEVERITIES:
        return TrustStatus.UNTRUSTED, worst
    return TrustStatus.DEGRADED, worst


def casts_doubt(incident: Incident) -> bool:
    """Does this incident still call its dataset's correctness into question?

    Only ``RESOLVED`` clears a dataset, because only ``RESOLVED`` carries
    passing verification — that is precisely the evidence that the data is
    correct again.

    ``FAILED`` is terminal but is *not* a clearance. It means a repair was
    attempted and could not succeed, so the data is still wrong and nobody is
    working on it any more. Treating it as closed-and-forgotten would hide the
    worst case behind the same green tick as a genuine fix.
    """
    return incident.state is not IncidentState.RESOLVED


def evaluate_trust(graph: LineageGraph, incidents: Iterable[Incident]) -> dict[str, DatasetTrust]:
    """Compute trust for every dataset in the graph.

    Only ``RESOLVED`` clears a dataset. See :func:`casts_doubt`.
    """
    open_incidents = [incident for incident in incidents if casts_doubt(incident)]

    by_dataset: dict[str, list[Incident]] = {}
    for incident in open_incidents:
        by_dataset.setdefault(incident.dataset, []).append(incident)

    result: dict[str, DatasetTrust] = {}

    # Pass one: a dataset's own incidents.
    for name in graph.datasets:
        direct = by_dataset.get(name, [])
        status, worst = _status_for_direct(direct)
        result[name] = DatasetTrust(
            dataset=name,
            status=status,
            open_incidents=len(direct),
            direct_incidents=len(direct),
            worst_severity=worst,
            last_incident_id=str(direct[-1].incident_id) if direct else None,
        )

    # Pass two: inherit doubt from upstream, attenuated to DEGRADED.
    for name in graph.datasets:
        current = result[name]
        if current.status is not TrustStatus.TRUSTED:
            continue

        tainted = sorted(
            ancestor
            for ancestor in graph.upstream(name)
            if result[ancestor].status is not TrustStatus.TRUSTED
        )
        if not tainted:
            continue

        inherited_count = sum(result[ancestor].direct_incidents for ancestor in tainted)
        result[name] = DatasetTrust(
            dataset=name,
            status=TrustStatus.DEGRADED,
            open_incidents=inherited_count,
            direct_incidents=0,
            inherited_from=tuple(tainted),
            worst_severity=worst_of(result[ancestor].worst_severity for ancestor in tainted),
        )

    return result


def impacted_by(graph: LineageGraph, incident: Incident) -> list[str]:
    """Datasets whose trust this one incident calls into question."""
    if incident.dataset not in graph.datasets:
        return []
    return graph.downstream(incident.dataset, include_self=True)


def untrusted_datasets(trust: dict[str, DatasetTrust]) -> list[str]:
    return sorted(name for name, entry in trust.items() if entry.status is TrustStatus.UNTRUSTED)


def trust_summary(trust: dict[str, DatasetTrust]) -> dict[str, int]:
    """Counts per status, for the dashboard's header."""
    summary = dict.fromkeys((status.value for status in TrustStatus), 0)
    for entry in trust.values():
        summary[entry.status.value] += 1
    return summary
