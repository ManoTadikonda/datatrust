# DataTrust — Interview Guide

Questions a data engineering interviewer is likely to ask about this project,
with answers grounded in what the code actually does.

---

## Pitches

### 30 seconds

DataTrust is a data reliability platform. Analytical data fails silently — the
pipeline succeeds, the dashboards render, and the numbers are wrong. It applies
the SRE loop to datasets: detect a failure, scope its blast radius, repair what
is safely repairable, and prove the repair worked before calling the data
trustworthy again. The differentiator is a Failure Lab that injects eight
reproducible failures and reports what the system actually did — including one
scenario that passes because the system *refuses* to repair a financial
discrepancy.

### 2 minutes — technical

The hard problem is the window between committing a Kafka offset and committing
a PostgreSQL transaction. There is no distributed transaction across the two, so
you choose which way to fail. I process, persist, then commit offsets — a crash
in that window replays the batch rather than losing it. Replay is safe because
every event carries a deterministic idempotency key and every fact table has a
unique constraint on it, so reapplication is absorbed by the database rather
than by application logic. The claim is exactly-once *effects* on analytical
outputs, not exactly-once processing, which I do not implement.

On top of that sits a quality engine with eleven configurable checks, an
incident state machine whose transition graph is data rather than scattered
conditionals, and a recovery engine with four idempotent, bounded strategies.
An incident reaches `RESOLVED` only when an independent verification passes at
both record and aggregate level — and that is a CHECK constraint in PostgreSQL,
not a code path someone can forget. Financial and schema failures are never
repaired automatically, in code, regardless of configuration.

### 5 minutes — architecture walkthrough

1. **Generation.** A deterministic generator emits referentially consistent
   events for five domains. Same seed, same stream — which is what makes
   scenario replay and benchmark comparison meaningful.
2. **Ingestion.** A bounded batch is polled, decoded and validated against
   versioned contracts. Invalid records become quarantine rows carrying
   field-level evidence and their Kafka coordinates; they do not abort the
   batch, because one malformed event must not stall a partition.
3. **The durable write.** Raw events, quarantine rows, batch bookkeeping and
   an offset checkpoint go into one transaction. Only then do broker offsets
   move. On restart the pipeline compares its checkpoint against the broker's
   committed offset and re-commits when ours is ahead, skipping a replay.
4. **Quality.** Eleven checks run against the stored rows. Checks report; they
   do not decide. Severity and recovery eligibility come from configuration.
5. **Incidents.** A failed check raises an incident, triaged onto a *route* —
   an incident whose records were isolated passes through `QUARANTINED` so the
   audit trail records containment.
6. **Recovery.** Eligible incidents get a bounded, idempotent repair.
   `rebuild_partition` reconstructs from immutable evidence and refuses to run
   when there is none, because writing an empty partition would delete real
   data and call it a repair.
7. **Verification.** Reconciles against raw evidence at record and aggregate
   level. Both must pass for `RESOLVED`.
8. **Lineage and trust.** Trust is computed from open incidents and propagated
   downstream, attenuating from `UNTRUSTED` to `DEGRADED`.

---

## Technical questions

### Kafka and delivery semantics

**1. What delivery guarantee does this give, exactly?**
At-least-once from Kafka. I never claim exactly-once delivery. What I claim is
exactly-once *effects* on analytical outputs, achieved by making reapplication a
no-op. The distinction matters: Kafka's exactly-once semantics cover
Kafka-to-Kafka, and the guarantee ends the moment your sink is a database.

**2. Why is `enable.auto.commit` set to false?**
Auto-commit advances offsets on a timer, independent of whether the records'
effects were persisted. A crash after an auto-commit but before the database
write loses data permanently. With it off, the pipeline commits explicitly after
the transaction returns, so the worst case is reprocessing.

**3. Walk me through the crash window.**
Between "transaction committed in PostgreSQL" and "offsets committed to Kafka".
Crash there and Kafka still believes the batch is unread, so it is redelivered.
The unique constraint absorbs every row, the batch reports duplicates rather
than accepts, and nothing is double-counted. Scenario 5 stages exactly this.

**4. Could you skip the replay entirely?**
Yes, and I do. The offset checkpoint is written *inside* the same transaction,
so after a crash the durable checkpoint is ahead of Kafka's committed offset.
On startup `reconcile_offsets` notices and re-commits, skipping work that would
have no effect.

**5. What happens to a tombstone?**
`message.value()` returns `None` for a null-valued record on a compacted topic.
It is routed to quarantine with its coordinates intact, reported as
`empty_payload` rather than as malformed JSON — different causes need different
evidence or triage goes down the wrong path. This was a bug CI caught, because
CI type-checks against the real `confluent-kafka` signatures and my local venv
had not installed it.

**6. Why one broker?**
The target is a laptop and the failures studied here are data failures, not
broker failures. Three brokers plus ZooKeeper would exhaust 16 GB and
demonstrate nothing about data reliability. `acks=all` and
`enable.idempotence` are set correctly, so the configuration is right even
though the cluster is small.

### Idempotency

**7. How is the idempotency key built?**
SHA-256 over length-prefixed `(event_type, entity_id, event_id)`. Length
prefixing matters: I originally joined with `|`, which is ambiguous when an id
contains the separator. `("a|b","c")` and `("a","b|c")` both render as `a|b|c`,
so two distinct events hashed identically and the second was silently dropped as
a duplicate. A test caught it.

**8. Why hash instead of a composite key?**
Fixed 64 characters, so it indexes cheaply on every fact table without three
columns propagating everywhere.

**9. Where is idempotency actually enforced?**
In the database — `UNIQUE (idempotency_key)` plus `ON CONFLICT DO NOTHING`.
Deliberately not in application logic, because a constraint keeps working across
process restarts and concurrent consumers, and an in-memory set does not.

**10. How do you know a replay did not double-count?**
Two ways. The pipeline reports duplicates separately from accepts, and a
property test asserts that replaying a stream never increases its financial
total. Conflating duplicates with quarantine would make a healthy replay look
like a data quality incident, which it is not.

### Databases and transactions

**11. Why enforce invariants in the schema rather than in code?**
Because a constraint cannot be forgotten. `RESOLVED` requiring passing
verification is the clearest case: it is the difference between a dashboard that
is honest and one that shows green because a job exited zero. Both layers
enforce it — the constraint is the guarantee, the domain check is the clear
error message.

**12. Why is `raw_events` append-only?**
Every recovery strategy rebuilds from it. If it can be rewritten, "rebuild from
trusted source" is circular and the whole safety argument collapses. Enforced
with a trigger, not a convention.

**13. What is the transaction boundary?**
One per batch. Raw events, quarantine rows, bookkeeping and the offset
checkpoint all commit together. Partial persistence would let an offset advance
past data that was never fully written.

**14. How do you test constraints?**
Integration tests against a real PostgreSQL 16 service in CI. 32 of them, each
corresponding to a claim in the architecture doc. Asserting a constraint exists
by reading the DDL is not the same as watching it reject a bad row.

### Data quality

**15. What makes a check useful?**
Structured evidence. A check that reports "failed" is nearly useless; one that
reports `customer_id: Field required` on three named rows is actionable. The
database enforces this with `CHECK (passed OR jsonb_array_length(evidence) > 0)`.

**16. How do you avoid false positives?**
Thresholds in configuration, and tests asserting that no check fires on valid
generated data. A check that cries wolf gets muted, and a muted check detects
nothing. The duplicate check has a rate threshold for exactly this reason: some
duplication is normal under at-least-once delivery.

**17. A check caught a bug in your own design — which?**
Failure was derived from a failing row count. But dataset-level checks —
freshness, volume anomaly — fail with *no individual row at fault*, and an empty
dataset broke the `rows_failed <= rows_scanned` invariant outright. Failure is
now evidence-driven.

**18. How do you handle late data?**
A watermark, and a second threshold past which an aggregate must be rebuilt
rather than incrementally updated — because by then the aggregate has already
been published. The evidence says which case applies.

### Schema evolution

**19. How do you detect incompatible changes?**
A registry classifies each version against the latest as backward, forward,
full, or breaking, by structural comparison. The subtlety is that version
markers (`event_type`, `schema_version`) necessarily differ between versions, so
including them made every pair look breaking — which is what the first
implementation did, until a test caught it.

**20. Why not Confluent Schema Registry?**
It is another service whose failure modes I am not studying. The registry here
is an in-process map plus a compatibility routine that answers the only question
the consumer asks: can I read this payload?

**21. Why can't schema drift be auto-repaired?**
Because deciding what a newly appeared field *means* is a human judgement. The
system can quarantine and escalate; it cannot infer intent.

### Recovery

**22. What makes a recovery strategy safe to run automatically?**
Idempotence, bounded attempts, and that it never invents data. `rebuild_partition`
is safe because its inputs are immutable, so rebuilding twice gives the same
partition. It refuses to run with no evidence — writing an empty partition would
delete real data and report success.

**23. Why does verification not re-run the detecting checks?**
Those checks are what the repair aimed at. Passing them again proves the repair
hit its target, not that the data is correct — a repair that deleted the
offending rows would pass. Verification reconciles against evidence instead and
asks a different question.

**24. Why two verification levels?**
Matching row counts with wrong sums is still broken data; correct sums over
missing rows is too. Neither alone is sufficient, so `passed` is defined as the
conjunction and the database enforces that definition.

**25. What stops infinite retries?**
A bounded attempt counter checked before any work begins. Exhausted attempts
land in `FAILED`. The retry path itself had a bug — a strategy failing before
the `VERIFYING` transition left the incident in `RECOVERING`, and retrying
attempted an illegal self-transition, so the first failure raised instead of
retrying.

### Lineage and trust

**26. Why dataset-level and not field-level?**
Field-level lineage from SQL parsing is wrong in interesting ways around
`SELECT *`, window functions and dynamic SQL. A lineage graph that is quietly
wrong is worse than one explicitly maintained, because people trust it.
Dataset-level answers the operational question with no inference.

**27. Why does trust attenuate?**
Strictly, everything downstream of bad data is untrustworthy. But a warehouse
where one broken partition turns everything red is one where nobody reads the
dashboard. Distinguishing "this is wrong" from "this depends on something wrong"
keeps the signal usable. It is a judgement call and a purist would disagree.

**28. What clears a dataset?**
Only `RESOLVED`, because only `RESOLVED` carries passing verification. This was
a bug: both `RESOLVED` and `FAILED` are terminal, so filtering on "open"
silently cleared datasets whose repair had given up — green over data nobody was
fixing.

### Testing and operations

**29. How do you know the Failure Lab is not rigged?**
Two tests sabotage the system and assert scenarios go red: disabling the
idempotency guard fails S1, and permitting money to be auto-repaired fails S7.
A lab that always prints PASS demonstrates nothing, and that is the normal
failure mode of demos like this.

**30. Why in-process doubles rather than mocks?**
Mocks assert that code called a function. The doubles let tests assert
*behaviour* — that a crash between persist and commit replays safely. The broker
keeps read position separate from committed offset precisely so that window can
be staged. The same behaviours are also tested against live PostgreSQL, because
the doubles are real code that could themselves be wrong.

**31. What would you do first in production?**
Replace the `require_transition_audit` trigger's 5-second time window with a
transition-id foreign key. It is currently a heuristic, not an invariant, and it
is race-prone. I would not ship it as-is.

**32. How would this scale?**
Horizontally by Kafka partition — the pipeline is partition-aware and offset
state is per-partition. The bottleneck would become PostgreSQL write throughput,
which is where the Parquet path and batched writes matter. The measured
degradation at a million events is in the in-memory test double, not the system.

---

## Honest limitations

- PySpark and Airflow are not implemented.
- The stack has never run on my machine (Docker Desktop setup incomplete); CI
  does all service-level verification.
- Single-node: no replication, rebalancing, or multi-tenancy.
- The transition-audit trigger is a heuristic, not an invariant.
- Synthetic data only. This has never handled real customer data, was never
  deployed anywhere, and was not built at or for any company.

## Resume bullets

Each is defensible from the code and the test suite:

- Built a data reliability platform in Python and SQL that detects, quarantines
  and automatically repairs analytical data failures, achieving exactly-once
  effects over at-least-once Kafka delivery via idempotent writes and
  transactional offset checkpointing.
- Designed a PostgreSQL schema that enforces correctness as constraints rather
  than convention — append-only evidence, unique idempotency keys, and incidents
  that cannot reach `RESOLVED` without passing independent two-level
  verification — all executed against a live database in CI.
- Implemented an eight-scenario failure-injection lab that reproducibly injects
  duplicate events, schema drift, consumer interruption and downstream
  corruption, verifies the system's response from observed state, and runs in
  CI; includes sabotage tests proving the lab can fail.
- Diagnosed and fixed a quadratic bottleneck that made event generation
  unusable above a few thousand events, restoring linear throughput measured at
  82,000 events/second over one million events, and cut the unit suite from 80
  seconds to under 4.

## Demo script

1. `make lab` — eight scenarios, 48 assertions, all computed from real state.
2. `.venv/bin/datatrust lab run --scenario S7 --verbose` — the system
   refusing to repair money. (`make lab-verbose` runs all eight; the Makefile
   targets take no arguments.)
3. `make up-dashboard` — live trust propagation and blast radius.
4. `python benchmarks/run.py --sizes 1000000` — reproducible throughput.
5. Open a CI run — the migrations executing against real PostgreSQL.
