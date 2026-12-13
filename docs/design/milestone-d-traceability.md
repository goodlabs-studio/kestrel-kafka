# Milestone D traceability matrix

**Status:** historical snapshot of the Milestone D delivery, kept because tests and design records cite its capability ids. It is not maintained and its status column is not a statement of current support. Scenario availability and execution support are derived from the runtime catalogue, backend capability advertisements and executable contracts; unfinished work is tracked in GitHub issues.

Maintained by every Milestone D slice. Columns: capability id (from [the baseline](milestone-d-design-baseline.md)), kfake feasibility (see [reconciliation](milestone-d-reconciliation.md) section 4), slice, status. `Exists` means already verified on `main` by the named authority; nothing else is a claim. `Unsupported` is a decided, tested refusal and does **not** count as complete for a T row (the assignment's rule): it is listed so the gap is explicit.

Feasibility: **N** native upstream call, **W** via the existing wrapper or engine, **X** infeasible on the pinned kfake. Status: `Exists`, `NotStarted`, `Red`, `Implementing`, `Verified`, `Blocked`, `Deferred`, `Unsupported`.

## Summary of remaining gaps (non-X rows), 2026-11-22

Rows that stay open after the last slice, by why. Everything marked X in the feasibility column is `Unsupported` and is not listed (never faked).

- **Not built, left on purpose:** D1-12 and D5a-07 (stale metadata: a hold on Metadata needs a contract kind of its own, see the row), D6-04 and D6-05 (flexible headers and families across clients). D3-05, D3-06, D5b-11 and D6-02 are Verified locally and D6-03 Partial since the last round of Milestone D.
- **Partial on purpose, limits stated in the row:** D3-02/03/04 (no out-of-sequence injection), D3-08 and D3-09 to D3-11 (no epoch transitions witnessed), D4-02 to D4-04, D4-08, D4-12, D4-14/15 (no stale-generation or instance fencing, consumer protocol epochs only through the heartbeat), D5a-01/02, D5a-09/10 (after-apply and other codes refused), D5b-02, D5b-05, D5b-09, D5b-13, D6-06 and D10a-01..05 (two clients only, parallel evidence), D6-02 and D6-03 (a fault applies at an older Produce version; an unsupported version closes the connection, no explicit UNSUPPORTED_VERSION answer), D6-08 (no mutual TLS or cipher refusals), D7-05 (no topology oracle), D7-08, D7-14 (bounded kfake log witness candidate requires native qualification), D8-01..04, D8-12, D9-04, D9-12/13, D9-16, D9-17/18 (retention is the host's life).
- **Connection-scoped rules and session security on the remote wire:** the `ConnectionRule` family on the `Faults` service and TLS, SASL and ACL options on session creation with write-only secrets are part of the surface ADR-0017 accepted on 2026-11-23 (rows C115 to C123).
- **Deferred:** D9-21 durable run recovery (Milestone E), remote topology as a rule action, shared mode, TLS on the host listener, publication of the host, the Python suite.
- **Blocked:** D10a-06 and D10a-07 (real-Kafka comparison) on #26.
- **Decision status of the remote rows:** ADR-0017 accepted the remote surface of catalogue rows C01 to C138 on 2026-11-23 (Experimental, pre-1.0). The extensions C139 to C171 and C200 to C217 were accepted on 2026-11-27 (#264, #280) on the same terms. A status below records verification, not decision status: the ADR index and ADR-0017 are authoritative.

## D1 topology

| ID | Feas. | Slice | Status |
|---|---|---|---|
| D1-01 add broker | N | exists (ADR-0011, #85) | Exists |
| D1-02 remove broker | N | exists (#85); controller removal refused | Exists |
| D1-03 restart keeping identity | X | none | Unsupported |
| D1-04 targeted leader move | N | exists (`MoveLeader`) | Exists |
| D1-05 targeted group coordinator move | N (patch 4) | exists (`MoveGroupCoordinator`, `CoordinatorMoveContract`) | Exists |
| D1-06 targeted txn coordinator move | N (patch 4) | exists (`MoveTransactionCoordinator`, `CoordinatorMoveContract`) | Exists |
| D1-07 global coordinator redistribution | N | S1 | Verified (`CoordinatorRehashContract`, real sidecar) |
| D1-08 topic recreate, new incarnation | N | `TopicIncarnationContract` | Verified for offsets and committed offsets on one partition (new topic id was already verified by `TopicsContract`); live-client recreate under traffic (D1.B07) is not exercised | Partial |
| D1-09 partition expansion | X | none (#90) | Unsupported |
| D1-10 atomic mutation or rejection | N | exists (typed refusals) | Exists |
| D1-11 topology snapshot | N | S3a | Verified locally: `state.read.topology` (brokers, named topics with identity and partition leaders, named group coordinators) through `TopologyContract`, leaders and coordinators agreeing with an unmodified Kafka client; no replica sets or in-sync replicas (kfake keeps none) |
| D1-12 stale metadata | W (timing only) | after S4 | NotStarted, and left so on purpose (assessed 2026-11-22): a hold on Metadata would need a contract of a new kind. `HoldContract` proves a hold by the **witness of its effect** (records, committed offsets, the last stable offset), and Metadata has none, so the existing contract cannot prove it; what a stale Metadata view means is a client behaviour (a stale leader answered NOT_LEADER, then a refresh), whose contract and whose backend-side hold on an effect-free API are a design to review, not a slice. Metadata holds stay refused naming the exact ids (`hold_test.go`) |
| D1-13 concurrent mutation ordering | N | S3a (documented, tested) | Verified locally: mutations are serialised in an order kestrel does not promise and each is accounted for (one of several creations of a topic wins, the rest already-exists; distinct creations all happen; concurrent leader moves all succeed and the epoch counts them), `TopologyContract` |

## D2 transport

| ID | Feas. | Slice | Status |
|---|---|---|---|
| D2-01 refuse connect | W | `ConnectionRule(Refuse)` (`fault.connection.refuse`): the next N accepted connections are reset at accept before any byte is read, `ConnectionClosed(REFUSED)`; contract on the real sidecar with a raw socket | Verified as close-at-accept (not ECONNREFUSED); broker-scoped selector refused; projected on the remote host as `ArmConnectionRule` and the others (rows C115 to C118 and C123 in both suites, the Go rows against the real sidecar: the refusal is waited on in the trace) |
| D2-02 close at an event | W | exists for Produce/OffsetCommit | Exists |
| D2-03 reset versus close | W | `fault.<phase>.reset.api-0` (before-apply, after-apply) on Produce; `ResetConnection`; proven by the generic fault contracts and a client-socket test (RST, never a clean end of stream) | Verified for Produce; other APIs and `before-send` refused; projected remotely as `ResetConnectionAction` (`fault.action.reset-connection.v1`, row C114 in both suites, real sidecar) |
| D2-04 stop reading | W | `ConnectionRule(StopReading(releaseAfter))` (`fault.connection.stop-reading`): the broker reads nothing from the connection from accept, which stays open; released by the bound or the session close; raw-client contract on the real sidecar | Verified (bound or close release; no release on signal; projected remotely as `ArmConnectionRule` (rows C115 to C118); a stall is recorded as `ConnectionStalled`, caused by the arming of its rule, and a wait for it finds that event (C161): evidence of the backend's own stall only, never of what a peer noticed, so the client's own behaviour stays the proof of the effect) |
| D2-05 suppress writes | W | exists (withhold) | Exists |
| D2-06 blackhole | W | `Blackhole(inputAfter, outputAfter, releaseAfter)` (`fault.connection.blackhole`): both directions stop at their boundaries | Verified on accepted connections only (a blackhole at 0,0 equals stop-reading); same limits as D2-04 |
| D2-07 / D2-08 stalls | W | `StallInput(afterBytes)` and `StallOutput(afterBytes)` (`fault.connection.stall-input`, `.stall-output`): bytes up to a declared byte boundary (mid-frame allowed), then held | Verified at byte boundaries (frame boundaries are the caller's arithmetic); same limits as D2-04 |
| D2-09 latency | W | `WithholdResponse(releaseAfter)` (`fault.before-send.withhold.api-N.bound`, Produce and OffsetCommit): the genuine response is delayed by at least the bound, the effect already applied; `HoldRequest(releaseAfter)` delays processing; `HoldContract` on the real sidecar asserts bounds, not order | Verified for Produce and OffsetCommit; per-connection or random latency, jitter and other APIs not built; not projected on the remote host |
| D2-10 timed release | W | `releaseAfter` on `HoldRequest`/`WithholdResponse`, cause `BOUND_EXPIRED`; an earlier explicit release or lost connection wins and the bound then changes nothing | Verified for Produce and OffsetCommit; projected on the remote host as `release_after_millis` (1 to 600000 ms, `fault.hold.timed.v1`, row C113 in both suites, real sidecar) |
| D2-11 per-connection target | W | exists (#120) | Exists |
| D2-12 broker-scoped target | W | exists | Exists |

## D3 producers and transactions

| ID | Feas. | Slice | Status |
|---|---|---|---|
| D3-01 PID and epoch observation | N | exists (`ProducerIdentity`) | Exists |
| D3-02 / 03 / 04 sequence, dedup, out of order | N | S2 + S8 (oracle) | Partial: an idempotent producer retrying after a lost acknowledgment is not duplicated (Java `LostAcknowledgmentRecoveryTest`, Go `TestAnIdempotentProducerRecoversFromALostAcknowledgmentWithoutADuplicate`); out-of-sequence injection is not built, and `NoUnjustifiedDuplicatesOracle` needs a complete log witness (bounded kfake candidate not yet qualified) |
| D3-05 `UNKNOWN_PRODUCER_ID` | W (before-apply error) | S2 | Verified locally: `fault.before-apply.error.api-0.code-59` joins the Produce error set; the generic `FaultExecutionContract` drives it with an unmodified Java producer (the client is told 59, the next Produce is acknowledged) and `unknown_producer_id_test.go` with franz-go (an idempotent client takes a new identity and retries, the log holds each record once). The two clients react differently, which the cell records rather than hides. After-apply and other codes stay refused |
| D3-06 epoch fencing | N (client driven) | S6 | Verified locally, as observable behaviour and no fault rule (kfake models the identity state natively): `ProducerEpochFencingTest` drives two unmodified transactional Java producers on one transactional id, the second takes the id over, the first is fenced on commit (`ProducerFencedException`) and the trace shows one producer id with two epochs, the later strictly greater. Epoch transitions on the wire (D3-08) and a fence injected by a rule remain as in D3-08 and D3-09 |
| D3-07 applied, ack lost | W | exists (ADR-0013) | Exists |
| D3-08 InitProducerId faults | N | S2f | Verified for the request fault (15, 31, 51, 53: protocol contract `RawErrorCodeContract`; the Java client recovery is `InitProducerIdFaultContract`, with the authorization codes' buffered-record case not driven, #282); epoch transitions are not witnessed | Partial |
| D3-09 / 10 / 11 txn init, enrolment, offsets | N | S2h | Verified for the request faults on AddPartitionsToTxn (15, 51, 90), AddOffsetsToTxn (15, 51, 90) and TxnOffsetCommit (15, 90) (`TransactionFaultContract`, unmodified transactional Java producer); transaction state and fencing are not witnessed | Partial |
| D3-12 EndTxn hold, fail, lost response | W | S2h, S6a | Partial: EndTxn typed errors before apply (15, 51, 90) verified; S6a: `HoldRequest` and `WithholdResponse` (signal and bound) on EndTxn (`fault.before-apply.hold.api-26.*`, `fault.before-send.withhold.api-26.*`) verified by `HoldContract` with an unmodified transactional Java producer and the last stable offset as the witness of the commit; a lost response is a withheld one whose connection is lost (the effect stays applied). An after-apply disconnect cell for EndTxn and the other transaction APIs are not built |
| D3-13 txn visibility | N | S6b | Verified for open, committed and aborted transactions as offsets and delivered-record counts (`TransactionVisibilityContract`, real sidecar with an unmodified transactional producer and consumers); never record contents; unresolved (ambiguous) commits not modelled |
| D3-14 recovery after ambiguous commit | N | S6c | Verified locally: `fault.after-apply-before-response.disconnect.api-26` and the reset cell lose the acknowledgment of an applied EndTxn; `TransactionAmbiguityContract` shows with an unmodified transactional producer that the commit was applied (the stable offset reached the log end), a read_committed reader sees the records exactly once, the fault and its close are recorded, no response is recorded for that EndTxn and a later transaction commits. What the client is told is reported, not asserted. No bites double for this cell yet |
| D3-15 coordinator move in a txn | X targeted | none | Unsupported |

## D4 groups

| ID | Feas. | Slice | Status |
|---|---|---|---|
| D4-01 FindCoordinator faults | N | S2a | Verified for before-apply codes 15 and 30 and the group predicate (`CoordinatorDiscoveryFaultContract`); stale discovery after a rehash is covered by client recovery in S3 | Partial |
| D4-02 / 03 / 04 classic state, generation, member | N | S3 | Verified for the witness (`GroupStateContract`, classic protocol, unmodified Java consumer); stale-generation enforcement is not witnessed | Partial |
| D4-05 / 06 session timeout, rebalance | N | S3b | Verified locally: a member that stops heartbeating without leaving (`close(Duration.ZERO)`) is removed by the session timeout and its partitions go to the other member; joins, leaves and expiries move the epoch and the assignment stays disjoint and complete (`GroupLifecycleContract`, unmodified Java consumers). Rebalances triggered by the coordinator moving or by topology change are not driven | Partial |
| D4-07 faults in join and sync | N | S2d | Heartbeat (22, 25, 27) and JoinGroup (15, 16, 25, 27) and SyncGroup (22, 25, 27) verified: rejoin or join despite the fault (`HeartbeatFaultContract`, `GroupJoinFaultContract`); after-apply answers and fencing not done | Partial |
| D4-08 static membership | N | S3 | Verified for the witness of an instance id; instance fencing is not exercised | Partial |
| D4-09 / 10 eager and cooperative | N (client side) | S3b | Verified locally: the client's rebalance callbacks show that RangeAssignor revokes everything the first member owned (even what it keeps) and CooperativeStickyAssignor only what moves, and the witness shows the resulting assignment (`GroupLifecycleContract`); the semantics are the client's, the backend is shown to support both |
| D4-11 OffsetCommit faults | W | exists (C1, C2) | Exists |
| D4-12 OffsetFetch errors | N | S2b | Verified for before-apply codes 15, 16, 30 and the group predicate (`OffsetFetchFaultContract`); holds on OffsetFetch are not offered | Partial |
| D4-13 committed offsets witness | N | exists (B4) | Exists |
| D4-14 / 15 consumer protocol epochs | N | S3b | Partial: a Java client on `group.protocol=consumer` is run by ConsumerGroupHeartbeat and never by JoinGroup, the group epoch moves with membership and the assignment transitions (revoked from one member, handed to the other); fencing of a stale member epoch is not driven (a fenced client recovers by itself) |
| D4-16 protocol specific witness | N | S3b | Verified locally: `state.field.group-state.protocol` says classic or consumer, as kfake holds it for the group (`GroupInfo.Type`, kfake patch 7; no longer inferred from requests, R03), and unknown for a group nobody joined; the epoch is then a generation or a member epoch | Verified |

## D5a response controls

| ID | Feas. | Slice | Status |
|---|---|---|---|
| D5a-01 / 02 typed errors and scopes | N | S2 (two APIs exist) | Partial |
| D5a-03 delay | W | S4b | Verified as bounded latency: `WithholdResponse(releaseAfter)` and `HoldRequest(releaseAfter)` (D2-09), a bound not an order; also projected remotely (C113) |
| D5a-04 / 05 suppress, hold, release | W | exists (C2) | Exists |
| D5a-06 throttle patching | X | none | Unsupported |
| D5a-07 stale metadata | W (timing) | after S4 | NotStarted, same reason as D1-12 |
| D5a-08 FindCoordinator rewriting | X | none | Unsupported |
| D5a-09 / 10 ListOffsets, Fetch errors | N | S2c | ListOffsets (3, 6, 29, `ListOffsetsFaultContract`) and Fetch (1, 6, 29, `FetchFaultContract`) verified for before-apply errors; after-apply, watermark and session faults not done | Partial |
| D5a-11 schema-aware patching | W | typed patches per API in `PatchOps`; per-key results and field validation remain (#59) | Implementing |
| D5a-12 provenance | W | exists | Exists |

## D5b log and state

| ID | Feas. | Slice | Status |
|---|---|---|---|
| D5b-01 / 04 record log witness | X | bounded kfake log witness | Candidate; native qualification pending |
| D5b-02 offsets (log start, HW, LSO) | N | exists (B4); S3 adds epoch | Partial |
| D5b-03 / 10 LSO, isolation | N | S6b: `state.field.partition-offsets.last-stable-offset` and `transaction.visibility.isolation` | Verified on kfake (the witness pins the LSO at an open transaction and releases it at commit or abort; read_committed ends at the LSO and read_uncommitted at the high watermark); not projected on the remote host (the field already travels in `PartitionOffsets`) |
| D5b-05 ListOffsets | N | S2c, S1 | Partial: ListOffsets error answers are verified (`ListOffsetsFaultContract`) and the log start a client sees after an advance is verified through D5b-06; ListOffsets by timestamp and the epoch fields are not exercised |
| D5b-06 offset out of range | N | S1 + `TopicIncarnationContract` | Verified: a real client reading below the advanced log start is told it is out of range (bites: it fails when the advance is a no-op) | Verified |
| D5b-07 truncation | X | none | Unsupported |
| D5b-08 log-start advance | N | S1 | Verified (`LogStartContract`, real sidecar) |
| D5b-09 fetch sessions | N | S2 | Partial: the session id, epoch and forgotten partitions of a Fetch are observed as a typed field (`FetchSessionContract`); there is no state witness of a fetch session |
| D5b-11 min-bytes, max-wait | N | client driven | Verified locally: `FetchWaitTest` drives an unmodified Java consumer: a Fetch that cannot fill `fetch.min.bytes` (an empty partition, or one small record against a large minimum) is held for about `fetch.max.wait.ms` and answered with what there is, and one that can is answered at once (one-sided bounds with a wide margin, never a speed measurement). Not a fault rule and no capability |
| D5b-12 leader epoch | N | S3a | Verified locally: `state.field.topology.leader-epoch` (kfake's partition epoch: how many times the partition changed leader), a leader move is a larger epoch |
| D5b-13 storage error injection | W | S2g | Partial: Fetch errors verified; append and storage-edge errors beyond the proven Produce set are not | Partial |
| D5b-14 snapshot guarantee | W | exists (at-least-frontier) | Exists |

## D6 protocol and security

| ID | Feas. | Slice | Status |
|---|---|---|---|
| D6-01 ApiVersions range | N | exists (ADR-0007) | Exists |
| D6-02 / 03 per-version applicability | N | S2 | Partial, verified locally (`version_applicability_test.go`): D6-02 a fault rule applies to a Produce at the version an older client speaks (franz-go pinned to the Kafka 2.0 versions, Produce v6) and at the newest, once each, and `RequestObserved` records the version the client spoke; D6-03 a request at a version the broker does not speak (ApiVersions v99, Produce v99) is never served as another version: kfake closes the connection with no answer where the protocol asks for UNSUPPORTED_VERSION on ApiVersions, the request is observed with its version and the close is recorded, nothing is written. The explicit UNSUPPORTED_VERSION answer is not available from this backend. Message-structure applicability (flexible headers, tagged fields: D6-04) is not driven |
| D6-04 / 05 / 06 flexible headers, families, client matrix | N | S10a | D6-06 Partial: two clients (Java and franz-go) have client-driven tests per behaviour family, recorded in `cross-client-matrix.md` as parallel evidence, and for one behaviour (recovery from a retriable Produce error) a real same-assertion run: one shared scenario definition run by both clients against the host over the real sidecar with the same outcome and digest (`CrossClientScenarioTest`, `crossclient_test.go`); D6-04 and D6-05 (older and newer protocol versions, flexible headers across client families) are NotStarted |
| D6-07 TLS endpoint (caller-supplied certificate) | N | S7a | Verified locally: `TlsContract` against the real sidecar with an unmodified Kafka client, frames observed and attributed under TLS (`adapter/cluster/tls_visibility_test.go`) |
| D6-08 certificate, trust, hostname and handshake failures | N | S7a | Partial: untrusted authority, wrong host, expired certificate and plaintext on a TLS endpoint are real client failures and never a pass; mutual TLS, protocol-version and cipher refusals and a server-side handshake fault rule are not provided |
| D6-09 SASL mechanisms | N | S7b | Verified locally: PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512 (`cluster.security.sasl.<mechanism>`) through `SecurityContract` with an unmodified Kafka client; no re-authentication, OAUTHBEARER or GSSAPI |
| D6-10 authentication failures | N | S7b | Verified locally: a wrong password or unknown user is answered SASL_AUTHENTICATION_FAILED and a mechanism no user has UNSUPPORTED_SASL_MECHANISM (the transport gives the answers kfake does not: it closes without a word and accepts any mechanism at the handshake); a client without SASL is closed and never served |
| D6-11 authorisation failures | N | S7b | Verified locally: `cluster.security.authorisation`, topic (29), group (30), transactional id (53) and cluster (31) denials, DENY over ALLOW, superuser bypass, through `SecurityContract` |
| D6-12 no credential leaks | W | S7b, remote security | Verified for the remote host: no password or key in events, capability ids, specification and derived texts, error text or the sidecar output (`SecurityContract`, `TlsContract`, `SidecarSecretsTest`); and on the wire the write-only secrets appear in no operation, `GetOperation`, refusal, capability list, finished trace or host output, and the request identity keeps only a keyed digest (rows C120 to C123, both suites, the Go ones searching the host's stdout and stderr). Not covered: TLS on the host's own listener |

## D7 evidence and oracles

| ID | Slice | Status |
|---|---|---|
| D7-01..04 request, response, rule, connection events | exists (ADR-0006) | Exists |
| D7-05 topology transitions | S1 / S3 | Partial: topology witnesses (S3a) and mutations exist in Java and on the wire (C106, C99 to C101); there is no oracle over topology witnesses |
| D7-06 witness provenance | exists (B4) | Exists |
| D7-07 attribution, unknown preserved | exists (ADR-0013) | Exists |
| D7-08 cursors, gap signals | exists on the host (`Cursors`), Java partial | Partial |
| D7-09 fault-applied oracle | exists | Exists |
| D7-10 counts, errors, order | S8 | Verified: observed order and "no error code in the run" (`TraceOraclesTest`, `TraceOracleRunnerTest`), request and response counts exactly, at least and at most on the complete trace (`CountOracle`, `CountOracleTest`, `EvidenceRunnerTest`); a response to a request the trace never saw is undecidable | Verified |
| D7-11 recovery oracle | S8, S11a | Verified: domain, runner, and the remote `RecoveryAssertion` driven by a real retrying franz-go client against kfake (row C112: a retriable fault recovers, a non-retriable one fails, a rule never applied is never a pass) | Verified |
| D7-12 negative over a complete interval | S8 | Verified (`CountOracle.neverReporting`, the count exactly zero with an error filter, since S19b `NeverObservedOracle`: complete trace, truncation and unreported errors never prove absence) | Verified |
| D7-13 state invariant oracle | S8 | Verified in the domain and through the engine (`StateInvariantOracle`: end offsets, committed offsets and their absence, commit not beyond the end, offsets never regressing between two witnesses; transitions need a frontier that orders the witnesses, else undecidable; `StateOraclesTest`, `EvidenceRunnerTest`); on the wire as `state_invariant` (an end-offset invariant passes and fails against the real sidecar, a witness no step took is INVALID: C100) | Verified |
| D7-14 no-duplicate oracle | exists (needs a complete log witness; candidate qualification pending) | Partial |
| D7-15 group recovery oracle | S8, S11a | Verified: `GroupRecoveryOracle` over the kfake group-state witness, on the wire (`GroupRecoveryAssertion`), driven by real franz-go consumers (rows C105, C109: a stable group passes, too few members fails, a second member joining advances the epoch, a group that never rebalanced fails). Classic protocol only | Verified |
| D7-16 transaction visibility oracle | S8, S11a | Verified: `TransactionVisibilityOracle` (domain, engine, wire `TransactionVisibilityAssertion`) over the partition-offsets witness with the last stable offset, driven by a real transactional franz-go producer against kfake (rows C110, C111); offsets and counts only, no record-level claim | Verified |
| D7-17 insufficiency explicit | exists (`AssertionEvidenceException`) | Exists |
| D7-18 run report (the evidence export until #205) | S8 | Verified: `EvidenceExport.toJson` (schema `kestrel.run-report.v1`, formerly `kestrel.evidence.v1`: terminal outcome, verdict and diagnostic assertions apart, outcome, assertion reasoning, diagnostics, steps, variant, trace and witness summary with provenance; deterministic; `null` evidence when the trace never completed) and `ScenarioResult.evidence` are verified in Java (`EvidenceExportTest`, `EvidenceRunnerTest`); the remote reference is `Run.evidence` (C90); the same document is served remotely by `Scenarios.ExportRunReport` (feature `scenario.report.v1`, a report and not the evidence: no event bodies or witness values, and the host archives no evidence; made once when the run ends, byte-identical on every read, BUSY while the run goes: C103, C104, C137) |

## D8 and D9 scenarios and remote runs

S5 (PR #190, merged) is accepted as part of the Experimental remote surface (ADR-0017 "Decisions for review (D9 scenario runs)"): a status below is a verification status, not a decision status.

| ID | Slice | Status |
|---|---|---|
| D8-01..04 definition, validation, ordered steps | S5 | Partial: a closed, schema-versioned definition with ordered steps `PrepareObservation`, `AwaitObservation`, `Arm`, `ReleaseHold`, validated without effect; typed parameters (D8-03) not built |
| D8-05 parallel branches, join and cancel policy | S9a, S9b | Verified (on the wire; Java engine `CompositionRunnerTest`, remote C84, C85) |
| D8-06 conditional by typed evidence | S9a, S9b | Verified (on the wire; conditions over witnesses: `WitnessAnswered`, `PartitionEndAtLeast`; C84, C85) |
| D8-07 bounded repetition | S9a, S9b | Verified (on the wire; iterations and `until`, `RETRIES_EXHAUSTED` in the engine; C84 refuses the unbounded); a repetition bounded by wall time alone is the run's deadline |
| D8-08 event-driven waits | exists (`PrepareObservation`/`AwaitObservation`) | Exists |
| D8-11 topology mutation steps | S10a | Verified (on the wire; `MutateStep` over the eight domain mutations, an unadvertised kind is UNSUPPORTED naming the ids, never applied: C99 to C101); what a backend advertises is the backend track's |
| D8-12 oracle and assertion steps | S10a | Partial (on the wire; counts (absence is the count exactly zero), observed order, recovery, state invariants, no loss, no unjustified duplicates, fault effectiveness decode into the domain's own oracles, fail closed, rows C99 to C102; group recovery is not on the wire, no group-state witness query exists; the bounded kfake log candidate enables log oracle acceptance, subject to native qualification) |
| D8-09 barriers | S9a, S9b | Verified (on the wire; branch barriers and external signals; C84, C85, C87) |
| D8-13 fragments with typed interfaces | S9a, S9b | Verified (on the wire; `Fragment`, typed parameters substituted into text slots; C86); only text is parameterised |
| D8-14 typed runtime bindings | S9a, S9b | Verified (on the wire): the named results of witness steps are the only runtime values, no global variable |
| D8-15 variants | exists (ADR-0007); S9d on the wire | Verified (on the wire; `ScenarioDefinition.variants`, requirements on API versions, features and client mode, premises, the declared client profile, selection recorded in `Run.selection`: C95 to C97 in Java and against the real sidecar); no requirement on a Kafka release as such exists in the engine |
| D8-16 / 17 per-step results, composition | S9a, S9b | Verified (on the wire: `Run.steps`; deterministic precedence among branch failures in the engine; C85, C88, C89) |
| D8-18 cleanup on all terminal paths | exists (runner restore) | Exists |
| D8-19 definition provenance | S9d, #205 | Verified (`Run.provenance`: digest of the portable definition's canonical meaning, never influenced by the execution target (C124), `Run.execution` for where it ran (C124, an implementation version only when reported, none today), schema version, name, the caller's revision, bound parameters, required capabilities, and the selected variant in `Run.selection`: C98); the digest is not a signature |
| D9-01 versioned portable typed schema | S5 | Verified (C74, C83) |
| D9-02 side-effect-free validation | S5 | Verified (C74; diagnostics are hints only) |
| D9-03 preflight against the backend | S5, #205 | Verified (C78, a run that ends UNSUPPORTED; since #205 the backend comes from the run's `ExecutionTarget`, never the definition, and the same definition is unsupported, runs, and runs after an upgrade: C125) |
| D9-04 stable run creation, ownership | S5, #205 | Partial (C75, C76, C129 to C131; the owner is the principal, not a session) |
| D9-05 asynchronous start and lifecycle | S5 | Verified (C75, C77) |
| D9-06 query status and step progress | S5, S9b | Verified (state, bootstrap servers and `Run.steps`: C85, C88, C89) |
| D9-07 cancel with consistent cleanup | S5 | Verified (C77) |
| D9-08 terminal outcome, assertions, evidence references | S5, S9c, #205 | Verified (verdict assertions for a pass or a failure and `diagnostic_assertions` for a cancellation or an infrastructure error, C135, C136; outcome, assertions and `Run.evidence`, a reference with provenance and no event bodies or witness values, absent for a run that never completed its trace: C90) |
| D9-09 / 10 run event stream and replay | S9c | Verified (`Scenarios.StreamRunEvents`: gap free sequences from creation, one terminal event last, replay from a cursor out of a bounded window, observation-lost for a cursor out of it, invalid for a future one: C91, C92, reader C94) |
| D9-11 idempotent submission | S5, #205 | Verified (C76; identity is definition plus target, C126; reconcilable through `Operations.Get` `run_creation_scope`, C129 to C131) |
| D9-12 / 13 isolation, ownership | exists (C73) for sessions | Partial |
| D9-14 / 15 typed errors, version rejection | S5 | Verified for runs (C74, C80, C83) |
| D9-16 host failure semantics | exists (C71, C72) for sessions; a killed-host Go test for runs | Partial (no recorded terminal outcome survives a host) |
| D9-17 / 18 retention, limits for runs | S5, S9c | Partial: limits Verified (caps C80, the retained event window and the streams open on a run, advertised: C92, C93); retention is the host's life and the run cap (never evicted), and **expiry is not built**: it would reverse the accepted-in-principle rule that a run is never evicted, which was the owner's decision: never-evict is retained for the current child host and expiry is deferred until long-lived or shared hosting has a result-retention and idempotency contract (decided 2026-11-22, ADR-0017 "Owner decisions of 2026-11-22") |
| D9-19 external barrier | S5, S9b | Verified (the final signal C75 and named barriers C85, C87) |
| D9-21 durable run recovery | none | Deferred (E) |

## D10

| ID | Slice | Status |
|---|---|---|
| D10a-01..05 client matrix | S10a | Partial: `docs/design/cross-client-matrix.md` records which behaviours are driven by the Java client and by franz-go; no third client library is available to the build, and no contract body is executed with both clients |
| D10a-06 / 07 real-Kafka comparison and report | S10, depends on #26 | Blocked |
| D10a-09 downstream regression | exists (G5) | Exists |
| D10b-01..03 manifest, shared contracts, refusal | exists (ADR-0004) | Exists |
| D10b-04 / 05 provenance, no fork | exists (ADR-0018) | Exists |
| D10b-07..09 robustness, stress, bounds | partial, each slice adds | Partial |
| D10b-12 witness authority | exists | Exists |
