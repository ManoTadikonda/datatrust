# DataTrust

[![CI](https://github.com/ManoTadikonda/datatrust/actions/workflows/ci.yml/badge.svg)](https://github.com/ManoTadikonda/datatrust/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/)

A fault-tolerant data reliability platform with automated detection,
quarantine, recovery, and verification.

> **Build in progress.** This README will become the full portfolio document in
> Phase 9. Until then it states only what is actually implemented and verified.
> See [`PLAN.md`](PLAN.md) for the architecture and [`PROGRESS.md`](PROGRESS.md)
> for the running log, including what is *not* done.

## The problem

Analytical data breaks quietly. A producer ships a schema change, a consumer is
restarted mid-batch, a payment event arrives twice, a derived partition is
overwritten by a bad backfill. The data keeps flowing and the dashboards keep
rendering — they are simply wrong, and nobody finds out until someone
reconciles revenue by hand.

DataTrust treats data failures the way SRE treats service failures: detect
them, scope their blast radius, repair what is safely repairable, and *prove*
the repair worked before calling the data trustworthy again.

## What works today

| Area | Status |
|------|--------|
| Versioned data contracts, 5 event domains | implemented, tested |
| Schema compatibility classification | implemented, tested |
| Deterministic synthetic event generator | implemented, tested, benchmarked |
| PostgreSQL schema + correctness constraints | implemented, **executed in CI** |
| Docker Compose stack | implemented, built in CI |
| Kafka ingestion, quality engine, recovery, Failure Lab | **not yet built** |

## Correctness model

The hard problem is the window between "Kafka offset committed" and "Postgres
transaction committed". There is no distributed transaction across the two, so:

1. **Process, persist, then commit offsets.** A crash in the window causes
   *reprocessing*, never loss. Delivery is **at-least-once from Kafka**.
2. **Idempotent writes make reprocessing harmless.** Every event carries a
   deterministic `idempotency_key`; fact tables enforce it with a UNIQUE
   constraint and insert with `ON CONFLICT DO NOTHING`.
3. **Raw evidence is immutable**, enforced by a trigger, not a convention.
4. **Resolution requires verification.** An incident reaches `RESOLVED` only
   when an independent reconciliation passes — a CHECK constraint, not a code
   path someone can forget.

The claim is **exactly-once effects on analytical outputs**, via at-least-once
delivery plus idempotent application. This is *not* a claim of Kafka
exactly-once transactional semantics.

## Verification

Every invariant above is executed against a real PostgreSQL 16 in CI, not
merely asserted in documentation:

```bash
make check        # lint, typecheck, unit tests
make migrate-check # parse migrations with the real PostgreSQL grammar
make up           # start Postgres + Kafka + worker
make test-integration
```

Current: **83 unit tests**, **22 schema-invariant tests** against live
PostgreSQL, ruff/format/mypy clean.

## Quick start

Requires Docker and Python 3.12.

```bash
make venv
make up
make test-integration
```

`make down` stops the stack; `make clean` also deletes its volumes.

## Honest limitations

- The ingestion pipeline, quality engine, recovery engine, and Failure Lab are
  **not implemented yet**. The platform cannot currently ingest an event.
- The stack has never been started on the author's machine (Docker Desktop
  setup incomplete); it is exercised in CI instead.
- No benchmarks beyond generator throughput have been run.
- Lineage is dataset-level by design, not field-level.
