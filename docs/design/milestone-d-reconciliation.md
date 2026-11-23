# Milestone D: repository reconciliation, decisions and traceability

Status: **Proposed**, written 2026-11-20 against `main` at ed51e5d. It reconciles [the baseline](milestone-d-design-baseline.md) (directions DEC-D01 to DEC-D20 approved by the owner) with what the repository does. It is not an implementation claim: the matrix below states what exists, what is built by Milestone D work, and what is `Unsupported` on kfake and why. Accepted ADRs control; where this document refines one it says so, and nothing here changes an accepted contract.

## 1. Mapping to the roadmap

The baseline's D1 to D10b are the roadmap's work units D1 to D10b (`kestrel-roadmap.md` section 4) and keep their issues: D1 #57 (and #55), D2 #60, D3 #63, D4 #64, D5a #59 (with #56, #58, #125 done), D5b #65 (#90, #62), D6 #66 and #67, D7 #69 (#68), D8 #93 and #33 (#13), D9 #144 (#54), D10a #7 and #26, D10b #91. The roadmap's "post-profile" status of Milestone D and its release independence (G6) are unchanged (DEC-D20).

## 2. Audit of what exists

| Family | Exists | Missing |
|---|---|---|
| D1 topology | six `ClusterMutation` kinds (create, delete, expand, add broker, remove broker, move leader), each behind `cluster.mutation.<kind>`; kfake advertises all but expand | topology snapshot witness, restart, coordinator movement (targeted and global), topic incarnation identity, stale metadata, conflict model |
| D2 transport | disconnect before and after apply (Produce), hold and withhold (Produce, OffsetCommit), per-connection identity | refuse-connect, reset versus close, stop-read, stalls, bounded latency, timer release |
| D3 producers and transactions | `ProducerIdentity` observation, lost acknowledgment of an applied Produce | producer and transaction witnesses, faults on the transaction APIs, EndTxn hold |
| D4 groups | OffsetCommit errors and holds, group selector, committed-offset witness | group state witness (generation, members), faults on Join, Sync, Heartbeat, FindCoordinator, OffsetFetch |
| D5a response controls | typed error before apply, disconnect, hold, withhold | generic error compilation beyond two APIs, delay, patching |
| D5b log and state | `PartitionOffsets` (log start, HW, LSO), `LogRead` (refused by kfake) | log-start advance, leader epoch, fetch-session fault, record metadata |
| D7 evidence | nine event types, `FaultEffectivenessOracle`, `NoLossOracle`, `NoUnjustifiedDuplicatesOracle`, truncation refused as proof | recovery oracle, count and order assertions, bounded negative over a complete interval, evidence export |
| D8 scenarios | ordered steps (`WaitFor`, `Inject`, `ReleaseHold`, `Mutate`, `Witness`), variants, premises, one deadline | parallel, conditional, repeat, barrier, fragment, parameter, binding, per-step result |
| D9 remote | sessions, events, state, faults and holds, idempotency, host-failure rows C71 to C73 | portable definition, validate, run create, get, cancel, run retention and limits, external barrier |
| D10 | contract suites, hold bites tests, ORKA shadow (G5) | cross-client matrix, real-Kafka harness (#26), second backend |

## 3. Decisions (consequential, for the final review)

**M-D1. Fault composition (DEC-D04).** ADR-0015 section 8 stands: overlapping rules, the earliest armed acts and the others are matched and visible. This document adds the *classification*, so that preflight can refuse what is statically known and the runner keeps reporting the rest (`Invalid`, "another rule won"). Effect categories: **state action** (apply, mutation), **response transformation** (typed error, later patch), **terminal disposition** (write, suppress, hold, close), **transport control** (refuse, stall, reset), **temporal** (delay, hold, release). Rules, by category pair, for rules that can select the same request:

| A \ B | state action | transformation | terminal | transport | temporal |
|---|---|---|---|---|---|
| state action | conflict (one boundary, one winner) | compatible | compatible | compatible | compatible |
| transformation | compatible | conflict on the same field, else unsupported | conflict | unsupported | compatible |
| terminal | compatible | conflict | conflict (one disposition) | unsupported | conditional: a hold resolves before any other disposition |
| transport | compatible | unsupported | unsupported | compatible by direction and connection | conditional: close resolves outstanding holds (ADR-0015 3a) |
| temporal | compatible | compatible | conditional | conditional | conflict on the same request |

"Conflict" and "unsupported" are never resolved by precedence of the engine: the earliest-armed rule acts, the other is recorded as matched, and the runner reports it. "Compatible" is not implemented until a contract proves the combination; a pair is refused with its ids until then. No composition is guessed.

**M-D2. Coordinator movement (DEC-D02).** Two distinct capabilities: `cluster.mutation.rehash-coordinators` (global; kfake `RehashCoordinators`) and, separately, any targeted move (`cluster.mutation.move-group-coordinator`, `...move-transaction-coordinator`). kfake offers no per-key relocation (ADR-0018 section 6), so the targeted ones stay `Unsupported` and are never served by the global rehash.

**M-D3. Outcome classification (DEC-D16).** The implemented order (`ScenarioExecutionService`, `StepScenarioRunner`) is the stage model of the baseline: definition (`Invalid`), compatibility and capability preflight (`Inapplicable`, `Unsupported`), execution (`Failed` for a disproved requirement, `InfrastructureError` when the trace or a premise cannot be trusted), then cancellation and deadline over the assertions' verdict, and cleanup failure converting any `Passed` into `InfrastructureError`. Accepted ADR-0012 fixes the cancellation precedence (cancelled, then deadline, then verdict), so a conclusive failure followed by cancellation is reported `Cancelled`, never `Passed`; the failure survives only as a diagnostic. The baseline row asking to preserve both is met by carrying the failed assertions as a diagnostic on `Cancelled`, which is additive (M-D6). Invalid versus Unsupported: a definition-stage `Invalid` is decided first, because the scenario is rejected before any backend is asked. This is what the code does. The rows of the aggregation table in `milestone-d-design-baseline.md` section 8 are pinned by one table-driven test, `OutcomeAggregationTest` (the host rows by C71 to C73, the no-applicable-variant row by `VariantSelectionTest`, parallel branches by the S9 slice). Writing it found that the code did **not** decide a definition-stage `Invalid` before capability preflight (a scenario with no assertions on a backend that also lacked a capability was `Unsupported`); `ScenarioRunner.validate` now makes it so, and the two rows that asked for more than the code kept are implemented additively: `Cancelled` and `InfrastructureError` carry the assertions that had been decided as a diagnostic (never a verdict), including after a cleanup failure, where the run now completes and judges its trace before it reports the failed cleanup.

**M-D4. Scenario and run model (DEC-D09 to D15).** The portable definition is a closed, versioned, typed message (sequential steps first: `Inject`, `WaitFor`, `ReleaseHold`, `Mutate`, `Witness`, and a closed set of declarative evidence assertions); no code, no closures. A **run** is a resource of its own: server-assigned immutable id, owner session, a creation key scoped to the session (equal canonical definition returns the run; a different one is `KEY_REUSED_WITH_DIFFERENT_REQUEST`), states `CREATED`, `RUNNING`, `TERMINAL` with an immutable `ScenarioResult`, retained in memory up to a cap, never durable (D9-21 is E). Host death never yields a result: a caller sees `UNAVAILABLE` or `HOST_RESTARTED` (C71, C72). Cancellation of a terminal run returns the recorded result. Parallel branches, conditionals, repetition, fragments and barriers (D8-05 to D8-14, D9-19) follow as a second step after a scenario-run slice exists; they are specified in the baseline and not reopened.

**M-D5. Capability manifest (DEC-D18).** The existing id scheme (ADR-0004: phase, API, action, error) is the manifest. A capability is added only with its contract (`HonestyCheck`); a new dimension (a protocol family, a precision) becomes part of the id, never a boolean.

**M-D6. Compatibility domains (DEC-D17).** New sealed variants and enum values are additive on the wire but not for Java switch consumers; pre-1.0 this is accepted (ADR-0014 pre-1.0 practice), and each addition is listed in the PR. Adding `ClusterMutation` kinds follows the existing pattern: a sealed variant, a capability id, a wire message in version 2 of the control protocol, a refusal in every backend that lacks it.

## 4. Backend feasibility on the pinned kfake (no fork needed for any row)

Read from the pinned source (`kfake@d6ea02a174bc`), not run; every "native" row still needs a contract before it is advertised.

* **Native, one public call:** `RehashCoordinators` (D1-07), `DeleteRecords` for a log-start advance (D5b-08, with offset-out-of-range following), topology reads (`TopicInfo`, `LeaderFor`, `CoordinatorFor`), `GroupInfo` for group witnesses (D4), `LastStableOffset` (D5b-03), TLS, SASL and ACL options (D6; TLS is applied after our `ListenFn`, so frames would be ciphertext: not claimable until proven).
* **Via the existing wrapper:** generic typed errors for other APIs (D5a, D3-08, D4-01 and 07 and 12), refuse-connect, reset versus close, latency and timer release (D2).
* **Unsupported, with the reason recorded:** broker restart keeping identity (kfake has no node up or down state), targeted group and transaction coordinator moves (global rehash only), partition expansion as a public call, throttle and schema-aware response patching (no re-encode path), record-level log witness (no public record read; a client read pollutes the trace), suffix truncation, replica and divergence, Streams groups.

## 5. Implementation plan and status

Each slice is red first, across Java, wire, sidecar and contract, and lands in a PR with its commands and results. Status values follow the baseline: `NotStarted`, `Specified`, `Red`, `Implementing`, `Verified`, `Blocked`, `Deferred`.

| Slice | Capabilities | Status |
|---|---|---|
| S1 log-start advance and global coordinator rehash as `ClusterMutation` kinds | D5b-08 (and D5b-06 by consequence), D1-07 | Verified locally (PR pending) |
| S2 generic typed errors for the APIs kfake can answer | D5a-01/02/09/10, D3-08, D4-01/07/12 | S2a FindCoordinator, S2b OffsetFetch, S2c ListOffsets and S2d Heartbeat and S2e JoinGroup and SyncGroup and S2f InitProducerId S2g Fetch and S2h the transaction APIs (AddPartitionsToTxn, AddOffsetsToTxn, EndTxn, TxnOffsetCommit) verified locally; after-apply answers, other codes and fencing state are not |
| S3 group state witness and richer partition offsets | D4-02..08, D4-13, D4-16, D5b-02/12 | S3 group state witness verified earlier; S3a topology witness (D1-11), concurrent mutation ordering (D1-13) and leader epoch (D5b-12) verified locally; S3b group lifecycle verified locally (D4-05/06, D4-09/10, D4-16; D4-14/15 Partial: no epoch fencing) |
| S4 transport faults: refuse-connect, reset, latency, timer release | D2-01/03/09/10 | S4a-1 reset (D2-03) verified locally; S4b timed release and latency (D2-09/10) verified locally (`releaseAfter`, `BOUND_EXPIRED`); S4c refuse-connect (D2-01, a connection-scoped rule, ADR-0015 amendment) verified locally as a close at accept; S4d connection stalls (D2-04/06/07/08: stop-reading, input and output byte boundaries, blackhole, bound- or close-released, no release on signal, no stall event) verified locally. `ResetConnection` and the timed release are projected on the host (S4e, Proposed, rows C113 and C114); connection-scoped rules (refuse, stalls, blackhole) are projected as their own family of the `Faults` service (Proposed, rows C115 to C119, decided in ADR-0017 "Decisions for review (connection rules and session security)", the owner's review pending) |
| S5 remote scenario runs (validate, create, get, cancel, retention, limits) | D8-01..04, D9-01..08, D9-11, D9-14..18 | First cut merged (PR #190, Proposed; D9-04 and D9-12/13/16/17/18 stay Partial, see the traceability matrix); S9c (evidence reference, run event stream and replay, stream and event limits) Verified locally; run expiry deliberately not built |
| S6 EndTxn hold and the transaction witness | D3-12/13/14 | S6a EndTxn hold and withhold (D3-12) verified locally through `HoldContract` (`HoldTraffic.Api.END_TXN`, witness: last stable offset); S6b D3-13 and D5b-03/10 verified locally through `TransactionVisibilityContract`; S6c D3-14 (after-apply loss of an EndTxn acknowledgment) verified locally through `TransactionAmbiguityContract` |
| S7 security options (ACL, SASL), TLS only after the frame-visibility proof | D6-07/08, D6-09/10/11, D6-12 | S7a TLS verified locally (D6-07; D6-08 Partial): the transport terminates TLS below the frame view; S7b SASL (D6-09), authentication failures (D6-10) and ACL authorisation (D6-11) verified locally, D6-12 Partial; the remote wire carries it as Proposed (`ClusterSpec.security`, write-only secrets, rows C120 to C123); D6-12 is Verified for the host too |
| S8 recovery and negative-interval oracles | D7-10/11/12 (earlier), D7-13, D7-15, D7-18 | D7-10/11/12 verified earlier; S8b (state invariants, group recovery against scripted witnesses, counts, evidence summary and export) Verified locally; D7-16 `TransactionVisibilityOracle` built and driven by a real transactional producer (S11a, rows C110, C111); D7-11 and D7-15 driven by real franz-go clients (C109, C112). D7-05 has no topology oracle |
| S9 parallel, conditional, repeat, barrier, fragments | D8-05..14, D9-19 | S9a (Java engine: parallel, conditional, repeat, barrier, external signal, fragments, parameters, per-step results) Verified locally; the remote projection (S9b, Proposed: `scenario.composition.v1`, rows C84 to C89) Verified locally |
| S10 cross-client and real-Kafka matrix | D10a | S10a (cross-client matrix of what two clients exercise, `cross-client-matrix.md`) Partial, with one real same-assertion run (`cross-client.textproto`, franz-go and a Java producer, same outcome and digest); the real-Kafka comparison (D10a-06/07) Blocked on #26 hosting and a pinned Kafka |

The last round added: the remote projection of connection rules and security options (above), the NotStarted rows kfake can support (D3-05, D3-06, D5b-11, D6-02 Partial with D6-03 Partial; D1-12 and D5a-07 assessed and left), and the cross-client run. [`milestone-d-status.md`](milestone-d-status.md) states the position honestly.

The full capability-to-scenario-to-test-to-status matrix lives in `milestone-d-traceability.md` and is updated by each slice.
