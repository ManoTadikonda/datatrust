# DataTrust

[![CI](https://github.com/ManoTadikonda/datatrust/actions/workflows/ci.yml/badge.svg)](https://github.com/ManoTadikonda/datatrust/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/)

**A fault-tolerant data reliability platform — it detects data failures,
explains their blast radius, repairs what is safely repairable, and proves the
repair worked before calling the data trustworthy again.**

---

## The problem

Analytical data fails differently from services. A service that breaks stops
answering and someone gets paged. Data that breaks keeps flowing: the pipeline
succeeds, the dashboards render, and the numbers are simply wrong. Nobody finds
out until someone reconciles revenue by hand.

A producer ships a schema change. A consumer is restarted mid-batch. A payment
event arrives twice. A backfill overwrites a partition. Each of these is
silent by default.

DataTrust applies the SRE loop — detect, scope, repair, **verify** — to
datasets instead of services.

## Watch it work

No Docker and no database needed:

```bash
make venv && make lab
```

```
id   scenario                           status     checks
S1   Duplicate events                   PASSED      5/5
S2   Schema drift                       PASSED      6/6
S3   Missing required fields            PASSED      6/6
S4   Late-arriving data                 PASSED      6/6
S5   Consumer interruption              PASSED      5/5
S6   Processing failure                 PASSED      6/6
S7   Financial reconciliation failure   PASSED      6/6
S8   Downstream data corruption         PASSED      8/8
overall: PASSED
```

Every verdict is computed from observed system state. `datatrust lab run` exits
non-zero if any scenario misbehaves, so CI checks this on every push rather
than it being demonstrated once by hand.

## The Failure Lab

Eight reproducible scenarios, each stating a prediction before breaking
something specific. They drive the **real** pipeline, quality engine, incident
manager and recovery engine — only the broker and stores are substituted, and
both enforce the same invariants as Kafka and PostgreSQL.

| # | Injected failure | Expected behaviour | Recovery |
|---|------------------|--------------------|----------|
| 1 | Duplicate events | Absorbed by the idempotency constraint; no duplicate effect | automatic |
| 2 | Schema drift | Quarantined, never silently accepted | **manual review** |
| 3 | Missing required fields | Quarantined with field-level evidence | **manual review** |
| 4 | Late-arriving data | Detected; affected aggregate rebuilt | automatic |
| 5 | Consumer interruption | Resumes with no loss and no double-count | automatic |
| 6 | Processing failure | Batch rolled back, offsets held, retry succeeds | automatic |
| 7 | Financial mismatch | Detected and **refused** for automatic repair | **manual review** |
| 8 | Downstream corruption | Rebuilt from evidence, verified, resolved | automatic |

**Scenario 7 passes by refusing.** If a payment says `$1.00` and its order says
`$500.00`, the system does not know which is right — so it escalates to a human
and declines to repair, *even when asked directly*. That is correct behaviour,
not a limitation.

Two tests deliberately sabotage the system to prove the lab can fail: disabling
the idempotency guard makes S1 go red, and permitting money to be auto-repaired
makes S7 go red. Without them every other result could be vacuous.

## What a repair actually looks like

A 194-row partition totalling `363,226.80` is corrupted — 40 rows dropped and
one amount inflated to `99,999`:

```
detected  → partition holds 154 rows, expected 194
            partition total 390249.29 differs from source by 27022.49
triaged   → eligible, strategy=rebuild_partition
recovered → 194 rows rebuilt from immutable evidence
verified  → record level ✓   aggregate level ✓
resolved  → DETECTED → TRIAGED → RECOVERING → VERIFYING → RESOLVED
after     → 194 rows, total 363226.80   (exact)
raw evidence unchanged: OK
```

## How correctness is achieved

There is no distributed transaction between Kafka and PostgreSQL, so the gap
between "offset committed" and "data durable" is handled, not wished away.

1. **Process, persist, then commit offsets.** A batch's raw events, quarantine
   rows, bookkeeping and durable offset checkpoint are written in **one
   transaction**; broker offsets move only after it returns.
2. **Idempotent writes make replay harmless.** Every event carries a
   deterministic `idempotency_key`; fact tables enforce it with a UNIQUE
   constraint and insert with `ON CONFLICT DO NOTHING`.
3. **Raw evidence is immutable**, enforced by a trigger.
4. **Resolution requires verification** at both record and aggregate level — a
   CHECK constraint, not a code path someone can forget.

**The claim is exactly-once *effects* on analytical outputs**, via at-least-once
delivery plus idempotent application. This project does **not** implement or
claim Kafka exactly-once processing.

`enable.auto.commit=False` is the single most load-bearing line of
configuration: auto-commit advances offsets on a timer, which would let them
move past records whose effects were never persisted.

## Invariants the database enforces

All executed against real PostgreSQL 16 in CI:

| Invariant | Mechanism |
|-----------|-----------|
| Raw evidence is immutable | trigger on `raw_events` |
| Replay cannot double-count | `UNIQUE (idempotency_key)` per fact table |
| `RESOLVED` requires verification | `CHECK (state <> 'RESOLVED' OR verification_passed)` |
| A failing check carries evidence | `CHECK (passed OR jsonb_array_length(evidence) > 0)` |
| Verification needs both levels | `CHECK (passed = (record AND aggregate))` |
| Every state change is audited | trigger requiring a transition row |

## Measured results

Apple M4, 10 cores, 16 GB, Python 3.12.15, lightweight profile.
Reproduce with `python benchmarks/run.py --sizes 10000 100000 1000000`.

| Workload | 10,000 | 100,000 | 1,000,000 |
|----------|-------:|--------:|----------:|
| Event generation | 99,539/s | 86,472/s | 82,577/s |
| Ingestion (decode → validate → persist → checkpoint) | 69,197/s | 57,087/s | 21,219/s |
| Replay of an ingested stream | 81,148/s | 48,383/s | 14,889/s |

Median batch latency is 11–12 ms at a batch size of 1,000.

**Why ingestion degrades at 1,000,000.** The in-memory repository snapshots its
whole store per transaction to provide rollback, which is O(rows) per batch and
therefore quadratic over a long run. That is a property of the test double, not
of the system — the PostgreSQL repository uses real transactions and copies
nothing. It is documented rather than hidden because the number would otherwise
look like a throughput ceiling, which it is not.

Verified test suite: **314 passing, 32 skipped** (integration tests skip when no
PostgreSQL is reachable; CI always has one).

| Suite | Count |
|-------|------:|
| Unit | 284 |
| Integration (live PostgreSQL) | 32 |
| Failure scenarios | 30 |

## Quick start

**Lightweight — no Docker, no database:**

```bash
make venv
make lab
```

```bash
.venv/bin/datatrust demo --events 2000
```

**Full stack:**

```bash
make up
```

```bash
make test-integration
```

```bash
make up-dashboard
```

The dashboard is at `http://localhost:8501`. `make down` stops the stack;
`make clean` also removes its volumes.

**Everything CI runs:**

```bash
make verify
```

## Dashboard

Reads system state rather than deciding it — it runs the Failure Lab live and
renders what came back. The lineage tab lets you pick a dataset and a severity
and see the resulting blast radius computed on the spot: an incident on
`analytics.fact_orders` puts 4 datasets in question, each with a plain-English
reason.

## Technology, and why

| Choice | Reason |
|--------|--------|
| **Kafka** (single broker, KRaft) | Partitioned, replayable log — replay is what makes recovery possible. No ZooKeeper; sized for a laptop. |
| **PostgreSQL** | The invariants are CHECK constraints and triggers. A store without them would move those guarantees into application code, where they are optional. |
| **Parquet** | Columnar analytical storage, with retained raw evidence. |
| **Decimal / NUMERIC** | Floats lose cents under aggregation. A project about detecting financial discrepancies cannot introduce rounding error in its own arithmetic. |
| **pydantic** | Contract validation that produces structured, queryable failure evidence rather than a boolean. |
| **Streamlit** | The dashboard is for inspecting state, not a product surface. |

Full rationale, including rejected alternatives, in
[`DESIGN_DECISIONS.md`](DESIGN_DECISIONS.md).

## Limitations

Stated plainly, because a portfolio project that hides these is less
believable, not more:

- **PySpark and Airflow are not implemented.** Phase 7 of the plan. The system
  works without them and adding them would widen the stack without making it do
  anything new.
- **The stack has never run on the author's machine.** Docker Desktop has not
  completed first-run setup here. CI does all service-level verification against
  real PostgreSQL. The lightweight path does run locally.
- **Single-node.** No replication, no rebalancing, no multi-tenancy.
- **Lineage is dataset-level, not field-level**, by design.
- **The lightweight repository is quadratic at high volume** (see above).
- **`require_transition_audit` uses a 5-second time window** to find the audit
  row. That is a heuristic, not a true invariant, and is race-prone; it should
  be replaced with a transition-id link.
- **Synthetic data only.** No real customer data has ever touched this.
- **Editable installs go stale when a new subpackage is added.** Hatchling's
  import hook caches its module map at install time. `make reinstall` fixes it;
  a proper fix is still open.

## Thirteen bugs the tests caught

A sample, all found by the suite rather than by inspection:

- **Idempotency keys collided.** Fields were joined with `|`, so `("a|b","c")`
  and `("a","b|c")` hashed identically — two distinct events, one silently
  dropped as a duplicate. Now length-prefixed before hashing.
- **The batch accounting invariant was tautological.** `duplicate_count` is
  derived as the complement of `accepted_count`, so the sum always balanced no
  matter what the write path did. It now reads back from storage.
- **Payments were credited to a random customer.** The id was always a *real*
  customer, so referential integrity passed while every per-customer aggregate
  was quietly wrong.
- **Trust treated `FAILED` like `RESOLVED`.** A recovery that gave up silently
  cleared its dataset's trust status — green over data nobody was fixing.
- **The recovery engine crashed instead of retrying.** A strategy failing before
  the `VERIFYING` transition left the incident in `RECOVERING`, and the retry
  path attempted an illegal self-transition.
- **The Kafka consumer would crash on a tombstone.** Surfaced only because CI
  type-checks against the real `confluent-kafka` signatures.

Full list in [`PROGRESS.md`](PROGRESS.md).

## Documentation

| Document | Contents |
|----------|----------|
| [`ARCHITECTURE.md`](ARCHITECTURE.md) | Components, layering, correctness argument |
| [`DESIGN_DECISIONS.md`](DESIGN_DECISIONS.md) | Choices, rejected alternatives, costs |
| [`PLAN.md`](PLAN.md) | Original design contract and phase criteria |
| [`PROGRESS.md`](PROGRESS.md) | Build log with verified results |
| [`docs/interview-guide/INTERVIEW_GUIDE.md`](docs/interview-guide/INTERVIEW_GUIDE.md) | Technical Q&A, pitches, walkthrough |

## License

MIT — see [`LICENSE`](LICENSE).
