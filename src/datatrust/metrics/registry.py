"""Prometheus metrics for the reliability loop.

Chosen to answer the questions an operator actually asks during an incident:
how far behind are we, how much is being quarantined, is recovery working, and
which datasets can I trust right now.

Counters are monotonic and labelled by the dimensions you would group by.
Histograms use buckets sized for a laptop-scale stack, not a cluster — a
default bucket set topping out at 10 seconds hides everything interesting when
batches take two milliseconds.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
    start_http_server,
)

from datatrust.logging import get_logger

logger = get_logger(__name__)

#: Seconds. Sized for in-process batches, which complete in milliseconds.
LATENCY_BUCKETS = (0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 30.0)


@dataclass
class MetricsRegistry:
    """All DataTrust metrics, on an isolated collector registry.

    Isolated rather than global so tests can build a fresh one; reusing the
    default registry makes metric values leak between tests and makes a
    failure impossible to interpret.
    """

    registry: CollectorRegistry

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()

        # --- ingestion ----------------------------------------------------
        self.events_total = Counter(
            "datatrust_events_total",
            "Events processed, by topic and outcome.",
            ["topic", "outcome"],
            registry=self.registry,
        )
        self.batches_total = Counter(
            "datatrust_batches_total",
            "Processing batches, by topic and status.",
            ["topic", "status"],
            registry=self.registry,
        )
        self.batch_duration = Histogram(
            "datatrust_batch_duration_seconds",
            "Wall time to process and durably persist one batch.",
            ["topic"],
            buckets=LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.consumer_lag = Gauge(
            "datatrust_consumer_lag_records",
            "Records behind the log end, by topic and partition.",
            ["topic", "partition"],
            registry=self.registry,
        )

        # --- quality ------------------------------------------------------
        self.check_runs_total = Counter(
            "datatrust_quality_check_runs_total",
            "Quality check executions, by check and result.",
            ["check_id", "result"],
            registry=self.registry,
        )
        self.check_duration = Histogram(
            "datatrust_quality_check_duration_seconds",
            "Time to evaluate one quality check.",
            ["check_id"],
            buckets=LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.rows_failed_total = Counter(
            "datatrust_quality_rows_failed_total",
            "Rows that failed a quality check.",
            ["check_id", "dataset"],
            registry=self.registry,
        )

        # --- incidents and recovery ---------------------------------------
        self.incidents_total = Counter(
            "datatrust_incidents_total",
            "Incidents raised, by category and severity.",
            ["category", "severity"],
            registry=self.registry,
        )
        self.incidents_open = Gauge(
            "datatrust_incidents_open",
            "Currently open incidents, by state.",
            ["state"],
            registry=self.registry,
        )
        self.recovery_runs_total = Counter(
            "datatrust_recovery_runs_total",
            "Recovery attempts, by strategy and outcome.",
            ["strategy", "outcome"],
            registry=self.registry,
        )
        self.recovery_duration = Histogram(
            "datatrust_recovery_duration_seconds",
            "Time for one recovery attempt.",
            ["strategy"],
            buckets=LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.verifications_total = Counter(
            "datatrust_verifications_total",
            "Verification runs, by result.",
            ["result"],
            registry=self.registry,
        )
        self.duplicates_prevented_total = Counter(
            "datatrust_duplicates_prevented_total",
            "Events whose reapplication was absorbed rather than double-counted.",
            ["source"],
            registry=self.registry,
        )

        # --- trust --------------------------------------------------------
        self.datasets_by_trust = Gauge(
            "datatrust_datasets_by_trust_status",
            "Datasets in each trust status.",
            ["status"],
            registry=self.registry,
        )
        self.data_freshness = Gauge(
            "datatrust_data_freshness_seconds",
            "Age of the most recent row, by dataset.",
            ["dataset"],
            registry=self.registry,
        )

    def expose(self) -> bytes:
        """Render the current values in Prometheus text format."""
        return generate_latest(self.registry)


METRICS = MetricsRegistry()


# -- recording helpers -------------------------------------------------------
# Thin wrappers so callers never touch label names directly; a typo in a label
# silently creates a second time series rather than failing.


def observe_batch(outcome: Any, *, metrics: MetricsRegistry | None = None) -> None:
    """Record one ingestion batch."""
    target = metrics or METRICS
    topic = outcome.topic
    target.batches_total.labels(topic=topic, status=outcome.status.value).inc()
    target.events_total.labels(topic=topic, outcome="accepted").inc(outcome.accepted_count)
    target.events_total.labels(topic=topic, outcome="quarantined").inc(outcome.quarantined_count)
    target.events_total.labels(topic=topic, outcome="duplicate").inc(outcome.duplicate_count)
    if outcome.duplicate_count:
        target.duplicates_prevented_total.labels(source="ingestion").inc(outcome.duplicate_count)
    if outcome.duration_ms is not None:
        target.batch_duration.labels(topic=topic).observe(outcome.duration_ms / 1000)


def observe_check(result: Any, *, metrics: MetricsRegistry | None = None) -> None:
    """Record one quality check result."""
    target = metrics or METRICS
    target.check_runs_total.labels(
        check_id=result.check_id, result="passed" if result.passed else "failed"
    ).inc()
    if result.duration_ms is not None:
        target.check_duration.labels(check_id=result.check_id).observe(result.duration_ms / 1000)
    if result.rows_failed:
        target.rows_failed_total.labels(check_id=result.check_id, dataset=result.dataset).inc(
            result.rows_failed
        )


def observe_recovery(
    outcome: Any,
    *,
    verification: Any | None = None,
    metrics: MetricsRegistry | None = None,
) -> None:
    """Record one recovery attempt and, when present, its verification."""
    target = metrics or METRICS
    strategy = str(outcome.strategy)
    result = "succeeded" if outcome.succeeded else "failed"
    target.recovery_runs_total.labels(strategy=strategy, outcome=result).inc()
    if outcome.duration_ms is not None:
        target.recovery_duration.labels(strategy=strategy).observe(outcome.duration_ms / 1000)
    if outcome.duplicates_prevented:
        target.duplicates_prevented_total.labels(source="recovery").inc(
            outcome.duplicates_prevented
        )
    if verification is not None:
        target.verifications_total.labels(
            result="passed" if verification.passed else "failed"
        ).inc()


def observe_trust(trust: dict[str, Any], *, metrics: MetricsRegistry | None = None) -> None:
    """Publish the current trust picture."""
    target = metrics or METRICS
    counts: dict[str, int] = {}
    for entry in trust.values():
        counts[entry.status.value] = counts.get(entry.status.value, 0) + 1
    for status, count in counts.items():
        target.datasets_by_trust.labels(status=status).set(count)


def snapshot(metrics: MetricsRegistry | None = None) -> dict[str, float]:
    """Current metric values, flattened. Used by tests and the dashboard."""
    target = metrics or METRICS
    values: dict[str, float] = {}
    for metric in target.registry.collect():
        for sample in metric.samples:
            labels = ",".join(f"{k}={v}" for k, v in sorted(sample.labels.items()))
            key = f"{sample.name}{{{labels}}}" if labels else sample.name
            values[key] = sample.value
    return values


def serve_metrics(port: int, *, metrics: MetricsRegistry | None = None) -> None:
    """Start the Prometheus scrape endpoint."""
    target = metrics or METRICS
    start_http_server(port, registry=target.registry)
    logger.info("metrics_server_started", port=port)
