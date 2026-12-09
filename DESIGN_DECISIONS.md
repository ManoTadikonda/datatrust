# Design decisions

Material choices, with the alternative that was rejected and why. Each one is
a thing an interviewer could reasonably push back on.

---

## 1. At-least-once delivery with idempotent writes, not exactly-once

**Decision.** Process, persist, then commit offsets. Make reapplication a
no-op via a unique constraint on a deterministic idempotency key.

**Rejected.** Kafka transactions with `read_process_write`.

**Why.** Kafka's exactly-once semantics cover Kafka-to-Kafka. The moment the
sink is PostgreSQL the guarantee ends, because there is no distributed
transaction across the two. Teams that believe otherwise ship double-counted
revenue. The honest claim is *exactly-once effects on analytical outputs*,
achieved by making duplicates harmless rather than impossible.

**Cost.** Every sink table needs a unique key and conflict handling. A
genuinely non-idempotent sink would not be safe under this design.

---

## 2. Raw evidence is append-only, enforced by a trigger

**Decision.** A `BEFORE UPDATE OR DELETE` trigger on `raw_events` raises.

**Rejected.** A convention, documented and reviewed.

**Why.** Every recovery strategy rebuilds from this table. If it can be
rewritten, "rebuild from trusted source" is circular and the system's central
safety argument collapses. Corrections create new curated rows with provenance
pointing at the recovery run; they never touch the evidence.

**Cost.** Resetting the table in tests needs `TRUNCATE` rather than `DELETE`.

---

## 3. `RESOLVED` requires passing verification, as a CHECK constraint

**Decision.** `CHECK (state <> 'RESOLVED' OR verification_passed IS TRUE)`,
plus the same rule in the domain model.

**Rejected.** Setting the state in application code after a successful run.

**Why.** "The recovery job finished" and "the data is correct" are different
claims, and conflating them is exactly how a dashboard comes to show green over
broken data. Encoding it as a constraint means no code path — including a
future one written by someone who has not read this file — can assert
resolution without evidence.

**Cost.** Two places enforce the same rule. That is deliberate: the constraint
is the guarantee, the domain check is the clear error message.

---

## 4. Verification does not re-run the detecting checks

**Decision.** Reconcile the repaired data against immutable raw evidence at
record and aggregate level.

**Rejected.** Re-running the quality checks that raised the incident.

**Why.** Those checks are what the repair was aimed at. Passing them again
proves the repair hit its target, not that the data is right — a repair that
deletes the offending rows would pass. Reconciling against evidence asks a
different question: does the data match what actually happened?

**Cost.** Verification needs a notion of "the source" for each dataset, which
is why lineage matters.

---

## 5. Money is never repaired automatically

**Decision.** `FINANCIAL_RECONCILIATION` and `SCHEMA_DRIFT` are ineligible for
automatic recovery in code, independent of configuration.

**Rejected.** Making it configurable, like every other threshold.

**Why.** If a payment says $1.00 and its order says $500.00, the system does
not know which is right. Picking one is a business judgement with financial
consequences. Making it a config flag means one careless YAML edit authorises
automatic changes to financial records. A test asserts the rule holds even when
configuration says otherwise.

**Cost.** These incidents sit in `MANUAL_REVIEW` until a human acts. That is
the intended behaviour, and scenario 7 passes by *refusing* to repair.

---

## 6. Dataset-level lineage, not field-level

**Decision.** An explicit graph of datasets and derivations, maintained in
code.

**Rejected.** Parsing SQL to infer column-level lineage.

**Why.** Field-level lineage from SQL parsing is a large project that is wrong
in interesting ways around `SELECT *`, window functions, and dynamic SQL. A
lineage graph that is quietly wrong is worse than one that is explicitly
maintained, because people trust it. Dataset-level answers the operational
question — what is in doubt — with no inference.

**Cost.** The graph must be updated when transforms change. A test asserts
every curated dataset still traces back to raw evidence.

---

## 7. Trust attenuates as it propagates

**Decision.** A dataset with its own critical incident is `UNTRUSTED`; one
merely derived from it is `DEGRADED`.

**Rejected.** Propagating `UNTRUSTED` transitively.

**Why.** Strictly, everything downstream of bad data is untrustworthy. But a
warehouse where one broken partition turns the whole dashboard red is a
warehouse where nobody reads the dashboard. Distinguishing "this is wrong" from
"this depends on something wrong" keeps the signal usable.

**Cost.** It is a judgement call, and a purist would disagree.

---

## 8. `FAILED` is not a clearance

**Decision.** Only `RESOLVED` restores trust. `FAILED` leaves a dataset
`UNTRUSTED`.

**Rejected.** Treating both terminal states as closed.

**Why.** This was a real bug, caught while writing tests. Both states are
terminal, so filtering on "open" silently cleared datasets whose repair had
given up. But `FAILED` means the data is still wrong *and nobody is working on
it* — arguably the state most deserving of a red marker, and it was showing
green.

---

## 9. In-process broker and store, not mocks

**Decision.** `MemoryBroker` and `MemoryRepository` implement the same
protocols and enforce the same invariants as Kafka and PostgreSQL.

**Rejected.** `unittest.mock` for the broker and database.

**Why.** Mocks assert that code called a function. These let tests assert
*behaviour* — that a crash between persist and offset-commit replays safely,
that a unique constraint absorbs a duplicate. `MemoryBroker` keeps read
position separate from committed offset precisely so the crash window can be
staged.

**Cost.** The doubles are real code that can itself be wrong, so the same
behaviours are also tested against live PostgreSQL in CI.

---

## 10. Checks report; policy decides

**Decision.** A check returns what it found. Severity, recovery eligibility and
strategy come from configuration and the incident manager.

**Rejected.** Checks that raise incidents directly.

**Why.** Separating them means thresholds are a config edit and policy is a
code review. It also makes checks trivially testable: no database, no incident
machinery, just rows in and a result out.

---

## 11. Decimal for money, everywhere

**Decision.** `Decimal` in Python, `NUMERIC` in PostgreSQL, thresholds parsed
from strings.

**Rejected.** `float`, which is faster and simpler.

**Why.** Floats lose cents under aggregation. A project whose headline feature
is detecting financial reconciliation failures cannot introduce rounding error
in its own arithmetic. A test asserts thresholds parse as `Decimal`.

---

## 12. Single-broker Kafka in KRaft mode

**Decision.** One broker, no ZooKeeper, memory-capped, with profiles for the
heavier services.

**Rejected.** A three-broker cluster for realistic replication.

**Why.** The target is a laptop. Three brokers plus ZooKeeper would exhaust a
16 GB machine and demonstrate nothing this project is about — the failures
studied here are data failures, not broker failures. `acks=all` and
`enable.idempotence` are set correctly so the configuration is right even
though the cluster is small.

**Cost.** Replication and rebalancing are not exercised.
