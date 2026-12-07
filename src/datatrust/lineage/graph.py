"""Dataset-level lineage and downstream impact analysis.

Explicitly dataset-level, not field-level. PLAN.md says so and the README
repeats it, because claiming field-level lineage without implementing it is
the kind of overstatement this project is trying not to make.

The graph is a directed acyclic graph of datasets. An edge means "the target
is derived from the source", so impact flows along the edges: if raw orders
are wrong, everything computed from them is in doubt.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from enum import StrEnum

from datatrust.errors import DataTrustError


class LineageError(DataTrustError):
    """The lineage graph is malformed."""


class Layer(StrEnum):
    """Where a dataset sits in the pipeline."""

    RAW = "raw"
    """Immutable evidence. Nothing upstream of it."""

    VALIDATED = "validated"
    """Contract-checked events."""

    CURATED = "curated"
    """Analytical facts and dimensions people query."""


@dataclass(frozen=True, slots=True)
class Dataset:
    """A node in the graph."""

    name: str
    layer: Layer
    description: str = ""

    def __str__(self) -> str:
        return self.name


@dataclass(frozen=True, slots=True)
class Edge:
    """A derivation: ``target`` is computed from ``source``."""

    source: str
    target: str
    transform: str

    def __str__(self) -> str:
        return f"{self.source} --{self.transform}--> {self.target}"


@dataclass
class LineageGraph:
    """Datasets and the derivations between them."""

    datasets: dict[str, Dataset] = field(default_factory=dict)
    edges: list[Edge] = field(default_factory=list)
    _downstream: dict[str, list[str]] = field(default_factory=dict, repr=False)
    _upstream: dict[str, list[str]] = field(default_factory=dict, repr=False)

    # -- construction -------------------------------------------------------

    def add_dataset(self, dataset: Dataset) -> None:
        if dataset.name in self.datasets:
            msg = f"dataset {dataset.name!r} is already registered"
            raise LineageError(msg)
        self.datasets[dataset.name] = dataset
        self._downstream.setdefault(dataset.name, [])
        self._upstream.setdefault(dataset.name, [])

    def add_edge(self, source: str, target: str, *, transform: str) -> None:
        for name in (source, target):
            if name not in self.datasets:
                msg = f"unknown dataset {name!r}; register it before adding edges"
                raise LineageError(msg)
        if source == target:
            msg = f"dataset {source!r} cannot derive from itself"
            raise LineageError(msg)

        edge = Edge(source=source, target=target, transform=transform)
        if any(existing.source == source and existing.target == target for existing in self.edges):
            msg = f"edge {source} -> {target} already exists"
            raise LineageError(msg)

        self.edges.append(edge)
        self._downstream[source].append(target)
        self._upstream[target].append(source)

        # A cycle makes "downstream" meaningless and would hang traversal.
        # Checked on insert so the graph is never in a broken state.
        if self._has_cycle():
            self.edges.pop()
            self._downstream[source].remove(target)
            self._upstream[target].remove(source)
            msg = f"edge {source} -> {target} would create a cycle"
            raise LineageError(msg)

    # -- traversal ----------------------------------------------------------

    def downstream(self, name: str, *, include_self: bool = False) -> list[str]:
        """Every dataset derived from ``name``, transitively.

        This is the blast radius: if ``name`` is wrong, each of these is in
        doubt until proven otherwise.
        """
        return self._walk(name, self._downstream, include_self=include_self)

    def upstream(self, name: str, *, include_self: bool = False) -> list[str]:
        """Every dataset ``name`` is derived from, transitively."""
        return self._walk(name, self._upstream, include_self=include_self)

    def direct_downstream(self, name: str) -> list[str]:
        self._require(name)
        return list(self._downstream[name])

    def direct_upstream(self, name: str) -> list[str]:
        self._require(name)
        return list(self._upstream[name])

    def path_between(self, source: str, target: str) -> list[str] | None:
        """A derivation path, or ``None`` if the two are unrelated."""
        self._require(source)
        self._require(target)
        if source == target:
            return [source]

        queue: deque[list[str]] = deque([[source]])
        seen = {source}
        while queue:
            path = queue.popleft()
            for following in self._downstream[path[-1]]:
                if following == target:
                    return [*path, target]
                if following not in seen:
                    seen.add(following)
                    queue.append([*path, following])
        return None

    def roots(self) -> list[str]:
        """Datasets with nothing upstream: the raw evidence."""
        return sorted(name for name in self.datasets if not self._upstream[name])

    def leaves(self) -> list[str]:
        """Datasets nothing is derived from: what people actually query."""
        return sorted(name for name in self.datasets if not self._downstream[name])

    def transforms_into(self, name: str) -> list[str]:
        self._require(name)
        return [edge.transform for edge in self.edges if edge.target == name]

    # -- internals ----------------------------------------------------------

    def _require(self, name: str) -> None:
        if name not in self.datasets:
            known = ", ".join(sorted(self.datasets))
            msg = f"unknown dataset {name!r}; known datasets: {known}"
            raise LineageError(msg)

    def _walk(self, name: str, adjacency: dict[str, list[str]], *, include_self: bool) -> list[str]:
        self._require(name)
        seen: set[str] = set()
        queue = deque(adjacency[name])
        while queue:
            current = queue.popleft()
            if current in seen:
                continue
            seen.add(current)
            queue.extend(adjacency[current])
        if include_self:
            seen.add(name)
        return sorted(seen)

    def _has_cycle(self) -> bool:
        """Depth-first cycle detection over the current edges."""
        visiting: set[str] = set()
        visited: set[str] = set()

        def visit(node: str) -> bool:
            if node in visiting:
                return True
            if node in visited:
                return False
            visiting.add(node)
            for following in self._downstream[node]:
                if visit(following):
                    return True
            visiting.discard(node)
            visited.add(node)
            return False

        return any(visit(name) for name in self.datasets)


def default_graph() -> LineageGraph:
    """The lineage of the shipped analytical model.

    Kept in code rather than inferred from SQL: inferring it would be guessing,
    and a lineage graph that is quietly wrong is worse than one that is
    explicitly maintained.
    """
    graph = LineageGraph()

    graph.add_dataset(Dataset("datatrust.raw_events", Layer.RAW, "Immutable event evidence"))
    graph.add_dataset(
        Dataset("datatrust.quarantine", Layer.RAW, "Events that failed their contract")
    )

    for name, description in [
        ("validated.orders", "Contract-checked order events"),
        ("validated.payments", "Contract-checked payment events"),
        ("validated.refunds", "Contract-checked refund events"),
        ("validated.customers", "Contract-checked customer updates"),
        ("validated.inventory", "Contract-checked stock movements"),
    ]:
        graph.add_dataset(Dataset(name, Layer.VALIDATED, description))
        graph.add_edge("datatrust.raw_events", name, transform="validate_contract")

    curated = [
        ("analytics.fact_orders", ["validated.orders"], "load_orders"),
        ("analytics.fact_order_lines", ["validated.orders"], "explode_order_lines"),
        ("analytics.fact_payments", ["validated.payments"], "load_payments"),
        ("analytics.fact_refunds", ["validated.refunds"], "load_refunds"),
        ("analytics.fact_inventory_movements", ["validated.inventory"], "load_inventory"),
        ("analytics.dim_customers", ["validated.customers"], "upsert_customers"),
    ]
    for name, sources, transform in curated:
        graph.add_dataset(Dataset(name, Layer.CURATED, f"Curated via {transform}"))
        for source in sources:
            graph.add_edge(source, name, transform=transform)

    # Aggregates sit on top of the facts, which is where blast radius gets
    # interesting: one bad order partition reaches revenue and reconciliation.
    graph.add_dataset(Dataset("analytics.daily_revenue", Layer.CURATED, "Revenue by day"))
    graph.add_edge(
        "analytics.fact_orders", "analytics.daily_revenue", transform="aggregate_revenue"
    )
    graph.add_edge(
        "analytics.fact_refunds", "analytics.daily_revenue", transform="subtract_refunds"
    )

    graph.add_dataset(
        Dataset("analytics.payment_reconciliation", Layer.CURATED, "Orders vs payments")
    )
    graph.add_edge(
        "analytics.fact_orders", "analytics.payment_reconciliation", transform="reconcile_payments"
    )
    graph.add_edge(
        "analytics.fact_payments",
        "analytics.payment_reconciliation",
        transform="reconcile_payments",
    )

    graph.add_dataset(
        Dataset("analytics.customer_activity", Layer.CURATED, "Purchases per customer")
    )
    graph.add_edge(
        "analytics.fact_orders", "analytics.customer_activity", transform="aggregate_customer"
    )
    graph.add_edge(
        "analytics.dim_customers", "analytics.customer_activity", transform="enrich_customer"
    )

    return graph
