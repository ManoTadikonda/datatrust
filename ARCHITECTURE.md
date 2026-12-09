# DataTrust — Architecture

How the system is put together, and why each piece is where it is.

---

## 1. The shape of the problem

Analytical data fails differently from services. A service that breaks stops
answering, and someone is paged. Data that breaks keeps flowing: the pipeline
succeeds, the dashboards render, and the numbers are simply wrong. The failure
is silent by default, and the people who would notice are the ones reading the
wrong numbers.

DataTrust borrows the SRE loop — detect, scope, repair, verify — and applies it
to datasets instead of services.

```
Generator ─▶ Kafka ─▶ Ingestion ─▶ raw_events (immutable)
                          │                │
                          │ invalid        │ valid
                          ▼                ▼
                     quarantine       Quality engine
                          │                │ failures
                          └────────┬───────┘
                                   ▼
                            Incident manager  ──▶ MANUAL_REVIEW
                                   │ eligible          (money, schema)
                                   ▼
                            Recovery engine
                                   │
                                   ▼
                       Independent verification
                          record + aggregate
                                   │ both pass
                                   ▼
                               RESOLVED
                                   │
                        Lineage ─ trust ─ dashboard
```

## 2. Layering

```
domain          contracts   quality   incidents   recovery   lineage   simulation
                     │          │         │          │          │
                     └──────────┴────┬────┴──────────┴──────────┘
                                     │  depends on protocols only
infrastructure         storage   ingestion   metrics   lab   api
                          │          │
                     psycopg    confluent-kafka
```

Domain packages may not import `psycopg`, `confluent_kafka`, `pyspark` or
`streamlit`. This is enforced by `tests/unit/test_layering.py`, which also
asserts it would catch a real violation rather than passing vacuously.

The ingestion pipeline depends on two protocols — `Repository` and `Consumer` —
never on a concrete database or broker. Two consequences follow:

* The processing loop can be tested exhaustively in-process, including crash
  scenarios that are awkward to stage against a real broker.
* A `lightweight` profile runs the whole reliability loop in one process, with
  no Kafka and no PostgreSQL, on a machine that cannot spare the RAM.

## 3. The correctness argument

There is no distributed transaction between Kafka and PostgreSQL, so the gap
between "offset committed" and "data durable" has to be handled, not wished
away.

**Order of operations, per batch:**

1. Poll a bounded batch.
2. Decode and validate. Invalid records become quarantine rows; they do not
   abort the batch, because one malformed event must not stall a partition.
3. Write accepted events, quarantine rows, batch bookkeeping, and the durable
   offset checkpoint **in one transaction**.
4. Only then commit offsets to the broker.

A crash between 3 and 4 replays the batch, which is harmless because every
write is idempotent. A crash before 3 loses nothing. On restart the pipeline
compares its durable checkpoint against the broker's committed offset and
re-commits when ours is ahead, skipping a replay that would be pure work.

**The claim:** at-least-once delivery from Kafka, plus idempotent application,
giving **exactly-once effects on analytical outputs**. This is deliberately
weaker than "exactly-once processing", which this project does not implement
and does not claim.

**What makes reapplication safe:** every event carries a deterministic
`idempotency_key`, hashed from `(event_type, entity_id, event_id)` with
length-prefixed framing. Fact tables enforce it with a UNIQUE constraint and
insert with `ON CONFLICT DO NOTHING`. The constraint, not application logic, is
the mechanism — which is why it keeps working across restarts and concurrent
consumers.

## 4. Invariants enforced by the database

These are CHECK constraints and triggers, not conventions, and all of them are
executed against a real PostgreSQL 16 in CI:

| Invariant | Mechanism |
|-----------|-----------|
| Raw evidence is immutable | `BEFORE UPDATE OR DELETE` trigger on `raw_events` |
| Replay cannot double-count | `UNIQUE (idempotency_key)` on every fact table |
| `RESOLVED` requires verification | `CHECK (state <> 'RESOLVED' OR verification_passed IS TRUE)` |
| A failing check carries evidence | `CHECK (passed OR jsonb_array_length(evidence) > 0)` |
| Verification needs both levels | `CHECK (passed = (record_level_passed AND aggregate_level_passed))` |
| A committed batch accounts for every record | `CHECK (accepted + quarantined + duplicate = record_count)` |
| Every state change is audited | `BEFORE UPDATE` trigger requiring a transition row |

## 5. Incident lifecycle

```
DETECTED ─▶ TRIAGED ─▶ QUARANTINED ─▶ RECOVERING ─▶ VERIFYING ─▶ RESOLVED
               │            │              │             │
               └────────────┴──────────────┴─────────────┴──▶ MANUAL_REVIEW
                                                          └──▶ FAILED
```

The graph is data (`LEGAL_TRANSITIONS`), not scattered conditionals, so it can
be inspected and tested. Illegal transitions raise. `RESOLVED` and `FAILED` are
terminal.

Triage produces a *route*, not a destination: an incident whose records were
isolated passes through `QUARANTINED` on its way to wherever it ends up, so the
audit trail records that the data was contained.

## 6. Recovery and verification

Four strategies — `replay_batch`, `deduplicate`, `rebuild_partition`, `retry` —
each idempotent and bounded. `rebuild_partition` refuses to run when there is
no evidence to rebuild from, because writing an empty partition would delete
real data and report it as a repair.

**Verification deliberately does not re-run the checks that raised the
incident.** Those checks are what the repair aimed at; passing them again
proves the repair hit its target, not that the data is correct. Verification
instead reconciles against immutable raw evidence at two levels:

* **record** — the rows that should exist do, exactly once, with nothing
  invented
* **aggregate** — the totals those rows sum to match the source

Both must hold. Matching row counts with wrong sums is still broken data.

## 7. Policy: what is never repaired automatically

`FINANCIAL_RECONCILIATION` and `SCHEMA_DRIFT` are ineligible for automatic
recovery **in code**, independent of configuration, so a mis-edited YAML file
cannot authorise automatic changes to financial records. Deciding which of two
disagreeing totals is correct, or what a newly appeared field means, are human
judgements.

## 8. Lineage and trust

Dataset-level lineage — explicitly not field-level, because claiming field-level
without implementing it would be the kind of overstatement this project avoids.
Cycles are rejected on insert, so the graph is never in a state where
"downstream" is meaningless.

Trust is computed from incidents and propagated along edges, attenuating:

| Situation | Status |
|-----------|--------|
| Own incident, HIGH or CRITICAL | `UNTRUSTED` |
| Own incident, lower severity | `DEGRADED` |
| Own incident, repair in flight | `REBUILDING` |
| Own incident, repair gave up (`FAILED`) | `UNTRUSTED` |
| Derived from an affected dataset | `DEGRADED` |
| Nothing open | `TRUSTED` |

Only `RESOLVED` clears a dataset, because only `RESOLVED` carries passing
verification. `FAILED` is terminal but is *not* a clearance: the data is still
wrong and nobody is working on it.

## 9. Repository layout

```
src/datatrust/
  contracts/    versioned event schemas, compatibility registry
  simulation/   deterministic event generation
  ingestion/    broker protocol, Kafka adapter, in-memory broker, pipeline
  storage/      repository protocol, PostgreSQL and in-memory implementations
  quality/      check framework, eleven checks, configuration loading
  incidents/    state machine, incident model, triage policy
  recovery/     strategies, verification, engine
  lineage/      graph, impact analysis, trust propagation
  metrics/      Prometheus registry and recording helpers
  lab/          the eight failure scenarios and their harness
sql/migrations/ schema, constraints, triggers
dashboard/      Streamlit UI
benchmarks/     reproducible measurements
```
