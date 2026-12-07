"""Lineage graph, impact analysis, and trust propagation."""

from __future__ import annotations

import pytest

from datatrust.enums import FailureCategory, Severity, TrustStatus
from datatrust.incidents import Incident, IncidentState
from datatrust.lineage import (
    Dataset,
    Layer,
    LineageError,
    LineageGraph,
    default_graph,
    evaluate_trust,
    impacted_by,
    trust_summary,
    untrusted_datasets,
)

pytestmark = pytest.mark.unit


@pytest.fixture
def graph() -> LineageGraph:
    return default_graph()


def _chain() -> LineageGraph:
    graph = LineageGraph()
    graph.add_dataset(Dataset("raw", Layer.RAW))
    graph.add_dataset(Dataset("mid", Layer.VALIDATED))
    graph.add_dataset(Dataset("leaf", Layer.CURATED))
    graph.add_edge("raw", "mid", transform="validate")
    graph.add_edge("mid", "leaf", transform="aggregate")
    return graph


def _incident(dataset: str, severity: Severity = Severity.CRITICAL, **kwargs) -> Incident:
    return Incident(
        failure_category=kwargs.pop("category", FailureCategory.DOWNSTREAM_CORRUPTION),
        dataset=dataset,
        severity=severity,
        **kwargs,
    )


class TestGraphConstruction:
    def test_duplicate_dataset_is_rejected(self) -> None:
        graph = LineageGraph()
        graph.add_dataset(Dataset("a", Layer.RAW))
        with pytest.raises(LineageError, match="already registered"):
            graph.add_dataset(Dataset("a", Layer.RAW))

    def test_edge_to_unknown_dataset_is_rejected(self) -> None:
        graph = LineageGraph()
        graph.add_dataset(Dataset("a", Layer.RAW))
        with pytest.raises(LineageError, match="unknown dataset"):
            graph.add_edge("a", "ghost", transform="t")

    def test_self_edge_is_rejected(self) -> None:
        graph = LineageGraph()
        graph.add_dataset(Dataset("a", Layer.RAW))
        with pytest.raises(LineageError, match="cannot derive from itself"):
            graph.add_edge("a", "a", transform="t")

    def test_duplicate_edge_is_rejected(self) -> None:
        graph = _chain()
        with pytest.raises(LineageError, match="already exists"):
            graph.add_edge("raw", "mid", transform="again")

    def test_a_cycle_is_rejected_and_leaves_the_graph_intact(self) -> None:
        """A cycle makes 'downstream' meaningless and would hang traversal."""
        graph = _chain()
        edges_before = len(graph.edges)
        with pytest.raises(LineageError, match="would create a cycle"):
            graph.add_edge("leaf", "raw", transform="loop")
        assert len(graph.edges) == edges_before
        assert graph.downstream("raw") == ["leaf", "mid"]


class TestTraversal:
    def test_downstream_is_transitive(self) -> None:
        assert _chain().downstream("raw") == ["leaf", "mid"]

    def test_upstream_is_transitive(self) -> None:
        assert _chain().upstream("leaf") == ["mid", "raw"]

    def test_include_self(self) -> None:
        assert "raw" in _chain().downstream("raw", include_self=True)

    def test_direct_neighbours_are_one_hop(self) -> None:
        graph = _chain()
        assert graph.direct_downstream("raw") == ["mid"]
        assert graph.direct_upstream("leaf") == ["mid"]

    def test_unknown_dataset_is_reported(self) -> None:
        with pytest.raises(LineageError, match="unknown dataset"):
            _chain().downstream("ghost")

    def test_path_between_related_datasets(self, graph: LineageGraph) -> None:
        path = graph.path_between("datatrust.raw_events", "analytics.daily_revenue")
        assert path is not None
        assert path[0] == "datatrust.raw_events"
        assert path[-1] == "analytics.daily_revenue"

    def test_path_between_unrelated_datasets_is_none(self, graph: LineageGraph) -> None:
        assert graph.path_between("analytics.daily_revenue", "datatrust.raw_events") is None

    def test_roots_are_the_raw_layer(self, graph: LineageGraph) -> None:
        assert "datatrust.raw_events" in graph.roots()

    def test_leaves_are_what_people_query(self, graph: LineageGraph) -> None:
        assert "analytics.daily_revenue" in graph.leaves()


class TestImpactAnalysis:
    def test_blast_radius_includes_the_dataset_itself(self, graph: LineageGraph) -> None:
        impacted = impacted_by(graph, _incident("analytics.fact_orders"))
        assert "analytics.fact_orders" in impacted

    def test_blast_radius_reaches_aggregates(self, graph: LineageGraph) -> None:
        impacted = impacted_by(graph, _incident("analytics.fact_orders"))
        assert "analytics.daily_revenue" in impacted
        assert "analytics.payment_reconciliation" in impacted

    def test_an_incident_on_raw_reaches_everything_derived(self, graph: LineageGraph) -> None:
        impacted = impacted_by(graph, _incident("datatrust.raw_events"))
        assert "analytics.daily_revenue" in impacted
        assert len(impacted) > 10

    def test_an_unknown_dataset_has_no_blast_radius(self, graph: LineageGraph) -> None:
        assert impacted_by(graph, _incident("nowhere.at.all")) == []


class TestTrustPropagation:
    def test_a_clean_graph_is_entirely_trusted(self, graph: LineageGraph) -> None:
        trust = evaluate_trust(graph, [])
        assert all(entry.is_trusted for entry in trust.values())

    def test_a_critical_incident_makes_its_dataset_untrusted(self, graph: LineageGraph) -> None:
        trust = evaluate_trust(graph, [_incident("analytics.fact_orders")])
        assert trust["analytics.fact_orders"].status is TrustStatus.UNTRUSTED

    def test_doubt_propagates_downstream_but_attenuates(self, graph: LineageGraph) -> None:
        """Marking the whole warehouse untrusted would make nobody look."""
        trust = evaluate_trust(graph, [_incident("analytics.fact_orders")])
        assert trust["analytics.daily_revenue"].status is TrustStatus.DEGRADED
        assert trust["analytics.daily_revenue"].direct_incidents == 0
        assert "analytics.fact_orders" in trust["analytics.daily_revenue"].inherited_from

    def test_doubt_does_not_propagate_upstream(self, graph: LineageGraph) -> None:
        trust = evaluate_trust(graph, [_incident("analytics.daily_revenue")])
        assert trust["analytics.fact_orders"].is_trusted

    def test_a_low_severity_incident_only_degrades(self, graph: LineageGraph) -> None:
        trust = evaluate_trust(graph, [_incident("analytics.fact_orders", Severity.LOW)])
        assert trust["analytics.fact_orders"].status is TrustStatus.DEGRADED

    def test_a_repair_in_flight_reads_as_rebuilding(self, graph: LineageGraph) -> None:
        """An operator reads 'being fixed' differently from 'nobody is on it'."""
        incident = _incident("analytics.fact_orders")
        incident.transition_to(IncidentState.TRIAGED, actor="t", reason="x")
        incident.transition_to(IncidentState.RECOVERING, actor="t", reason="x")
        trust = evaluate_trust(graph, [incident])
        assert trust["analytics.fact_orders"].status is TrustStatus.REBUILDING

    def test_a_resolved_incident_restores_trust(self, graph: LineageGraph) -> None:
        """Resolution means verification passed, which is the evidence of trust."""
        incident = _incident("analytics.fact_orders")
        for state in (IncidentState.TRIAGED, IncidentState.RECOVERING, IncidentState.VERIFYING):
            incident.transition_to(state, actor="t", reason="x")
        incident.record_verification(passed=True)
        incident.transition_to(IncidentState.RESOLVED, actor="t", reason="verified")

        trust = evaluate_trust(graph, [incident])
        assert trust["analytics.fact_orders"].is_trusted
        assert trust["analytics.daily_revenue"].is_trusted

    def test_a_failed_incident_keeps_the_dataset_untrusted(self, graph: LineageGraph) -> None:
        """FAILED is terminal but it is not a clearance.

        Only RESOLVED carries passing verification. A repair that was tried
        and could not succeed leaves the data wrong with nobody working on
        it — the worst case, not a green tick.
        """
        incident = _incident("analytics.fact_orders")
        incident.transition_to(IncidentState.TRIAGED, actor="t", reason="x")
        incident.transition_to(IncidentState.FAILED, actor="t", reason="gave up")

        trust = evaluate_trust(graph, [incident])
        assert trust["analytics.fact_orders"].status is TrustStatus.UNTRUSTED
        assert trust["analytics.daily_revenue"].status is TrustStatus.DEGRADED

    def test_only_resolved_clears_a_dataset(self, graph: LineageGraph) -> None:
        """Spelled out, because this is the distinction that matters."""
        from datatrust.lineage.trust import casts_doubt

        for state in (
            IncidentState.DETECTED,
            IncidentState.TRIAGED,
            IncidentState.QUARANTINED,
            IncidentState.MANUAL_REVIEW,
            IncidentState.FAILED,
        ):
            incident = _incident("analytics.fact_orders")
            incident.state = state
            assert casts_doubt(incident), state

        resolved = _incident("analytics.fact_orders")
        resolved.state = IncidentState.RESOLVED
        assert not casts_doubt(resolved)

    def test_worst_severity_wins(self, graph: LineageGraph) -> None:
        trust = evaluate_trust(
            graph,
            [
                _incident("analytics.fact_orders", Severity.LOW),
                _incident("analytics.fact_orders", Severity.CRITICAL),
            ],
        )
        assert trust["analytics.fact_orders"].worst_severity is Severity.CRITICAL
        assert trust["analytics.fact_orders"].open_incidents == 2

    def test_explanations_are_actionable(self, graph: LineageGraph) -> None:
        trust = evaluate_trust(graph, [_incident("analytics.fact_orders")])
        assert "CRITICAL" in trust["analytics.fact_orders"].explain()
        assert "Derived from" in trust["analytics.daily_revenue"].explain()

    def test_summary_counts_every_dataset(self, graph: LineageGraph) -> None:
        trust = evaluate_trust(graph, [_incident("analytics.fact_orders")])
        summary = trust_summary(trust)
        assert sum(summary.values()) == len(graph.datasets)

    def test_untrusted_list_is_the_direct_hits(self, graph: LineageGraph) -> None:
        trust = evaluate_trust(graph, [_incident("analytics.fact_orders")])
        assert untrusted_datasets(trust) == ["analytics.fact_orders"]


class TestDefaultGraph:
    def test_it_is_acyclic(self, graph: LineageGraph) -> None:
        for name in graph.datasets:
            assert name not in graph.downstream(name)

    def test_every_curated_dataset_traces_back_to_raw(self, graph: LineageGraph) -> None:
        """A curated dataset with no path to evidence could not be rebuilt."""
        for name, dataset in graph.datasets.items():
            if dataset.layer is not Layer.CURATED:
                continue
            assert "datatrust.raw_events" in graph.upstream(name), name

    def test_every_edge_names_a_transform(self, graph: LineageGraph) -> None:
        assert all(edge.transform for edge in graph.edges)
