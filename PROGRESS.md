# DataTrust — Progress

Live build log. Every claim here is backed by a command that was actually run.
Anything authored but not executed is listed under **Not yet verified**.

Last updated: 2026-12-08

---

## Environment

| Item | Value |
|------|-------|
| Host | macOS (Darwin 25.5.0), Apple Silicon, 10 cores, 16 GB RAM |
| Python | 3.12.15 via `uv` (host system Python is 3.9.6 and is not used) |
| Docker | Docker Desktop 29.9.2 — **first-run setup not completed; daemon down** |
| Java | not installed on host (Spark would run in a container) |

## Status by phase

| Phase | Status |
|-------|--------|
| 1 — Foundation | **complete and green in CI**; stack unstarted locally |
| 2 — Ingestion | **pipeline, storage, Kafka adapter and CLI done** |
| 3 — Contracts & quality | **contracts, 11 checks, incidents and triage done** |
| 4 — Recovery | **strategies, verification and engine done** |
| 5 — Failure Lab | **all eight scenarios implemented and passing** |
| 6 — Lineage & observability | **lineage, trust, metrics and dashboard done** |
| 7 — Spark & Airflow | not started |
| 8 — Performance | **reproducible benchmark script; 10k/100k/1M measured** |
| 9 — Portfolio polish | **README, architecture, decisions, interview guide done** |

## Completed and verified

Commands run, with results:

- `ruff check src tests` → **All checks passed**
- `ruff format --check src tests` → **clean**
- `mypy` → **no issues in 19 source files**
- `pytest tests/unit` → **314 passed in 3.4s**
- `pytest` (full) → **314 passed, 32 skipped** (integration skips with no server)
- `python scripts/migrate.py --check-only` → **3 migrations, 68 statements, parsed cleanly**
- `docker compose config -q` → **valid**
- `python benchmarks/run.py --sizes 10000 100000 1000000` → see below

### Benchmarks (Apple M4, 10 cores, 16 GB, Python 3.12.15, lightweight profile)

| Workload | 10,000 | 100,000 | 1,000,000 |
|----------|-------:|--------:|----------:|
| Generation | 99,539/s | 86,472/s | 82,577/s |
| Ingestion | 69,197/s | 57,087/s | 21,219/s |
| Replay | 81,148/s | 48,383/s | 14,889/s |

Ingestion degrades at 1,000,000 because the in-memory repository snapshots its
whole store per transaction to provide rollback — O(rows) per batch, quadratic
over a long run. That is the test double, not the system; the PostgreSQL
repository uses real transactions and copies nothing. Documented rather than
hidden, because the number would otherwise read as a throughput ceiling.

**CI run 2 (commit `3aa2252`) — all three jobs green:**

| Job | Result |
|-----|--------|
| Lint, types, unit tests | success (18s) |
| Schema invariants against PostgreSQL 16 | success (28s) |
| Compose and image build | success (39s) |

The schema job applied all three migrations to a live PostgreSQL service and
ran the 22 invariant tests. The append-only trigger, the
RESOLVED-requires-verification constraint, and idempotent replay are therefore
executed behaviour, not design intent.

Implemented:

- Versioned event contracts for all five domains, `OrderPlaced` at v1 and v2.
- Contract registry with backward/forward/full/breaking classification.
- Config with `docker` and `lightweight` profiles; structured logging; typed
  transient-vs-permanent error hierarchy.
- Three SQL migrations (authored, not executed — see below).
- Deterministic synthetic event generator, referentially consistent.

## Measured results

Generator throughput, this host, `seed=1`, after replacing O(n^2) selection
with O(1) indexes:

| Events | Before | After |
|--------|--------|-------|
| 1,000 | 6,877/s | 72,914/s |
| 4,000 | 312/s | 55,876/s |
| 16,000 | (did not finish) | 43,517/s |
| 64,000 | (did not finish) | 43,247/s |
| 256,000 | (did not finish) | 66,882/s |

The unit suite dropped from 80s to 1.9s as a side effect — it was slow for the
same reason.

## Failure Lab

`datatrust lab run` runs all eight scenarios, each in an isolated lab driving
the real pipeline, quality engine, incident manager and recovery engine.
Measured on this host, seed 20261206:

| id | scenario | status | assertions |
|----|----------|--------|-----------|
| S1 | Duplicate events | PASSED | 5/5 |
| S2 | Schema drift | PASSED | 6/6 |
| S3 | Missing required fields | PASSED | 6/6 |
| S4 | Late-arriving data | PASSED | 6/6 |
| S5 | Consumer interruption | PASSED | 5/5 |
| S6 | Processing failure | PASSED | 6/6 |
| S7 | Financial reconciliation failure | PASSED | 6/6 |
| S8 | Downstream data corruption | PASSED | 8/8 |

S7 passes by *refusing* to repair. That is the correct behaviour, not a gap.

Two tests deliberately sabotage the system to prove the lab is not rigged:
disabling the idempotency guard makes S1 fail, and permitting money to be
auto-recovered makes S7 fail. Without those, every scenario result could be
vacuous.

## Bugs found by the test suite

1. **Idempotency key collision.** Keys were built by joining fields with `|`,
   which is ambiguous for ids containing `|`: `("a|b","c")` and `("a","b|c")`
   hashed identically, so one of two distinct events would be silently dropped
   as a duplicate. Now length-prefixed before hashing.
2. **Version markers broke compatibility checks.** The structural comparison
   counted `schema_version` itself as a differing field, so every pair of
   versions classified as `BREAKING`. Markers are now excluded.
3. **Payments were attributed to a random customer** rather than the one who
   placed the order, which would corrupt per-customer aggregates while still
   passing referential integrity checks.
4. **The generator never emitted v1 orders**, so the backward-compatibility
   path was never exercised by real data. Now mixed at `v1_order_rate`.
5. **A fact table's constraint was named for a table that does not exist.**
   `fact_inventory_movements` carried `fact_inventory_idempotency_uniq`. Found
   by a test asserting every fact table has an idempotency constraint.
6. **The Dockerfile copied an untracked directory.** `configs/` existed
   locally but held no tracked files, and git does not track empty
   directories, so the image build failed on a fresh clone. Found by CI; now
   guarded by a test asserting every COPY source is tracked.
7. **The batch accounting invariant was tautological.** `duplicate_count` is
   derived as the complement of `accepted_count`, so the sum always equalled
   `record_count` no matter what the write path did. The pipeline now reads
   back how many rows actually carry the batch id and compares.
8. **Check failure was derived from a row count.** Dataset-level checks —
   freshness, volume anomaly — fail without any individual row being at
   fault, and an empty dataset broke the `rows_failed <= rows_scanned`
   invariant outright. A check now fails when it produces evidence.
9. **Triaged incidents skipped QUARANTINED.** Missing-field incidents went
   straight to MANUAL_REVIEW even though ingestion had isolated the records,
   so the audit trail lost the fact that the data was ever quarantined.
10. **The recovery engine crashed instead of retrying.** A strategy that
    failed before the VERIFYING transition left the incident still in
    RECOVERING, and the retry path attempted RECOVERING -> RECOVERING, which
    the state machine correctly refuses. The first failed attempt raised
    rather than retrying — the opposite of what a retry path exists for.
11. **Trust treated FAILED like RESOLVED.** Both are terminal, so a failed
    recovery silently cleared its dataset's trust status. But only RESOLVED
    carries passing verification; FAILED means the repair could not succeed
    and the data is still wrong with nobody on it. Such a dataset now reads
    UNTRUSTED, which is the case most deserving of a red marker.
12. **Editable installs go stale on every new subpackage.** Hatchling's
    import hook caches its module map at install time, so adding `lineage/`
    broke every `datatrust` import until reinstall. An attempt to replace the
    hook with a plain `src/` path entry produced a `.pth` that Python did not
    honour, so it was reverted; `make reinstall` is the documented remedy.
    **Still open**, and the honest status is "worked around, not fixed".
13. **The Kafka consumer would crash on a tombstone.** `message.value()`
   returns `None` for a null-valued record on a compacted topic. Surfaced
   only because CI installs the full dependency set and so type-checks
   against real confluent-kafka stubs, where a local venv built piecemeal did
   not. Tombstones are now quarantined with their coordinates intact.

## Outstanding

Not started, in rough dependency order:

- Storage layer (psycopg) and Parquet writers
- Kafka producer/consumer, offset checkpointing, batch bookkeeping
- Quality engine (0 of 10 check classes)
- Incident state machine code (tables exist, logic does not)
- Recovery engine and independent verification
- Failure Lab (0 of 8 scenarios)
- Lineage graph, impact analysis, trust propagation
- Prometheus metrics, Streamlit dashboard, Grafana
- PySpark jobs, Airflow DAGs
- Benchmarks at 10k / 100k / 1M
- `ARCHITECTURE.md`, `DESIGN_DECISIONS.md`, interview guide, README rewrite
- `lightweight` profile is an enum value that nothing honors yet

## Not yet verified

- **No SQL has been executed on this machine.** Docker Desktop still has not
  completed first-run setup, so the stack has never started locally.
  Mitigated two ways: the migrations are parsed against the real PostgreSQL
  grammar (libpg_query) in the unit suite, and CI runs a PostgreSQL service
  that executes them and the 22 schema-invariant tests. Local execution
  remains unverified.
- No end-to-end or scenario tests exist yet.
- The application image builds only in CI; it has not been built locally.
- The `require_transition_audit` trigger matches an audit row within a
  5-second window. That is a heuristic, not a true invariant, and is
  race-prone. It needs replacing with a transition-id link.

## Resume command

```bash
cd ~/Desktop/datatrust && cat PROGRESS.md && .venv/bin/python -m pytest tests/unit -q
```
