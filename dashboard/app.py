"""DataTrust dashboard.

Every number here is read from system state: the lab runs the real pipeline,
quality engine and recovery engine, and the page renders what they produced.
Nothing is hardcoded, and where a value is not known the page says so rather
than inventing one.

Run with:  streamlit run dashboard/app.py
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

# Allow `streamlit run dashboard/app.py` from a checkout without installing.
SRC = Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from datatrust.enums import TrustStatus  # noqa: E402
from datatrust.lab import SCENARIOS, run_all  # noqa: E402
from datatrust.lab.models import ScenarioStatus  # noqa: E402
from datatrust.lineage import (  # noqa: E402
    default_graph,
    evaluate_trust,
    impacted_by,
    trust_summary,
)

STATUS_COLOUR = {
    ScenarioStatus.PASSED: "🟢",
    ScenarioStatus.FAILED: "🔴",
    ScenarioStatus.INCONCLUSIVE: "🟡",
    ScenarioStatus.ERRORED: "🔴",
}

TRUST_COLOUR = {
    TrustStatus.TRUSTED: "🟢",
    TrustStatus.DEGRADED: "🟡",
    TrustStatus.UNTRUSTED: "🔴",
    TrustStatus.REBUILDING: "🔵",
}


st.set_page_config(page_title="DataTrust", page_icon="🛡️", layout="wide")


@st.cache_data(show_spinner="Running the Failure Lab…")
def _lab_results(seed: int) -> list[dict[str, Any]]:
    """Run every scenario and flatten the results for display."""
    return [
        {
            "id": result.scenario_id,
            "scenario": result.name,
            "status": result.status.value,
            "icon": STATUS_COLOUR[result.status],
            "passed": sum(1 for a in result.assertions if a.passed),
            "total": len(result.assertions),
            "incident_state": result.incident_state or "—",
            "trail": " → ".join(result.incident_trail) if result.incident_trail else "—",
            "repaired": result.records_repaired,
            "duplicates_prevented": result.duplicates_prevented,
            "verified": result.verification_passed,
            "ms": result.duration_ms or 0,
            "expected": result.expected_behaviour,
            "policy": result.recovery_policy,
            "assertions": [
                {
                    "check": a.description,
                    "expected": str(a.expected),
                    "observed": str(a.observed),
                    "passed": a.passed,
                }
                for a in result.assertions
            ],
            "evidence": result.detection_evidence,
            "notes": result.notes,
        }
        for result in run_all(seed=seed)
    ]


def _header(results: list[dict[str, Any]]) -> None:
    st.title("🛡️ DataTrust")
    st.caption(
        "A fault-tolerant data reliability platform — detection, quarantine, "
        "recovery, and verification."
    )

    passed = sum(1 for r in results if r["status"] == "PASSED")
    assertions = sum(r["total"] for r in results)
    repaired = sum(r["repaired"] for r in results)
    prevented = sum(r["duplicates_prevented"] for r in results)

    columns = st.columns(4)
    columns[0].metric("Scenarios passing", f"{passed}/{len(results)}")
    columns[1].metric("Assertions checked", assertions)
    columns[2].metric("Records repaired", repaired)
    columns[3].metric("Duplicate effects prevented", prevented)

    if passed != len(results):
        st.error(
            f"{len(results) - passed} scenario(s) did not behave as predicted. "
            "The prediction stands; the system is at fault."
        )


def _failure_lab_tab(results: list[dict[str, Any]]) -> None:
    st.subheader("Failure Lab")
    st.write(
        "Each scenario states a prediction, injects a specific failure, then "
        "reports what the system actually did. Results are computed from "
        "observed state — none of them are hardcoded."
    )

    table = pd.DataFrame(
        [
            {
                "": r["icon"],
                "ID": r["id"],
                "Scenario": r["scenario"],
                "Status": r["status"],
                "Checks": f"{r['passed']}/{r['total']}",
                "Incident ends": r["incident_state"],
                "ms": r["ms"],
            }
            for r in results
        ]
    )
    st.dataframe(table, use_container_width=True, hide_index=True)

    chosen = st.selectbox(
        "Inspect a scenario",
        options=[r["id"] for r in results],
        format_func=lambda i: f"{i} — {next(r['scenario'] for r in results if r['id'] == i)}",
    )
    detail = next(r for r in results if r["id"] == chosen)

    st.markdown(f"**Expected behaviour** — {detail['expected']}")
    st.markdown(f"**Recovery policy** — {detail['policy']}")
    if detail["trail"] != "—":
        st.markdown(f"**Incident trail** — `{detail['trail']}`")

    st.markdown("**Assertions**")
    st.dataframe(
        pd.DataFrame(
            [
                {
                    "": "✅" if a["passed"] else "❌",
                    "Check": a["check"],
                    "Expected": a["expected"],
                    "Observed": a["observed"],
                }
                for a in detail["assertions"]
            ]
        ),
        use_container_width=True,
        hide_index=True,
    )

    if detail["evidence"]:
        st.markdown("**Detection evidence**")
        st.dataframe(pd.DataFrame(detail["evidence"]), use_container_width=True, hide_index=True)

    for note in detail["notes"]:
        st.info(note)


def _lineage_tab() -> None:
    st.subheader("Lineage and trust")
    graph = default_graph()

    st.write(
        f"{len(graph.datasets)} datasets, {len(graph.edges)} derivations. "
        "Lineage is dataset-level by design, not field-level."
    )

    names = sorted(graph.datasets)
    broken = st.selectbox(
        "If this dataset had an open incident…",
        options=names,
        index=names.index("analytics.fact_orders"),
    )
    severity = st.select_slider(
        "…at this severity", options=["LOW", "MEDIUM", "HIGH", "CRITICAL"], value="CRITICAL"
    )

    from datatrust.enums import FailureCategory, Severity
    from datatrust.incidents import Incident

    incident = Incident(
        failure_category=FailureCategory.DOWNSTREAM_CORRUPTION,
        dataset=broken,
        severity=Severity(severity),
    )
    impacted = impacted_by(graph, incident)
    trust = evaluate_trust(graph, [incident])

    st.markdown(f"**Blast radius** — {len(impacted)} dataset(s) called into question")

    rows = []
    for name in sorted(trust):
        entry = trust[name]
        if entry.status is TrustStatus.TRUSTED:
            continue
        rows.append(
            {
                "": TRUST_COLOUR[entry.status],
                "Dataset": name,
                "Trust": entry.status.value,
                "Why": entry.explain(),
            }
        )
    if rows:
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
    else:
        st.success("Nothing downstream is affected.")

    summary = trust_summary(trust)
    columns = st.columns(len(summary))
    for column, (status, count) in zip(columns, summary.items(), strict=True):
        column.metric(status.title(), count)

    st.markdown("**Derivations**")
    st.dataframe(
        pd.DataFrame(
            [
                {"Source": e.source, "Transform": e.transform, "Target": e.target}
                for e in graph.edges
            ]
        ),
        use_container_width=True,
        hide_index=True,
    )


def _correctness_tab() -> None:
    st.subheader("How correctness is achieved")
    st.markdown(
        """
Delivery from Kafka is **at-least-once**. A batch's raw events, quarantine
rows, bookkeeping and durable offset checkpoint are written in **one
transaction**, and broker offsets are committed only after it returns. A crash
in that window replays the batch, which is safe because every write is
idempotent.

The claim is **exactly-once effects on analytical outputs** — not Kafka
exactly-once transactional semantics, which this project does not implement.

An incident reaches `RESOLVED` only when an independent verification passes at
**both** record and aggregate level. Matching row counts with wrong sums is
still broken data. That rule is a CHECK constraint in PostgreSQL, not a code
path someone can forget.

Financial reconciliation and schema drift are **never** repaired
automatically. Choosing between two disagreeing totals, or deciding what a
newly appeared field means, are human judgements.
        """
    )


def main() -> None:
    with st.sidebar:
        st.header("Controls")
        seed = st.number_input(
            "Seed", value=20261206, step=1, help="The same seed reproduces the same run."
        )
        if st.button("Re-run the lab"):
            _lab_results.clear()
        st.caption(f"{len(SCENARIOS)} scenarios available")

    results = _lab_results(int(seed))
    _header(results)

    lab_tab, lineage_tab, correctness_tab = st.tabs(
        ["Failure Lab", "Lineage & trust", "Correctness"]
    )
    with lab_tab:
        _failure_lab_tab(results)
    with lineage_tab:
        _lineage_tab()
    with correctness_tab:
        _correctness_tab()


if __name__ == "__main__":
    main()
