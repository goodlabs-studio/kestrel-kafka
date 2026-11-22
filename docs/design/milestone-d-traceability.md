# Milestone D traceability matrix

Maintained by every Milestone D slice. Columns: capability id (from [the baseline](milestone-d-design-baseline.md)), kfake feasibility (see [reconciliation](milestone-d-reconciliation.md) section 4), slice, status. `Exists` means already verified on `main` by the named authority; nothing else is a claim. `Unsupported` is a decided, tested refusal and does **not** count as complete for a T row (the assignment's rule): it is listed so the gap is explicit.

Feasibility: **N** native upstream call, **W** via the existing wrapper or engine, **X** infeasible on the pinned kfake. Status: `Exists`, `NotStarted`, `Red`, `Implementing`, `Verified`, `Blocked`, `Deferred`, `Unsupported`.

## D1 topology

| ID | Feas. | Slice | Status |
|---|---|---|---|
| D1-01 add broker | N | exists (ADR-0011, #85) | Exists |
| D1-02 remove broker | N | exists (#85); controller removal refused | Exists |
| D1-03 restart keeping identity | X | none | Unsupported |
| D1-04 targeted leader move | N | exists (`MoveLeader`) | Exists |
| D1-05 targeted group coordinator move | X | none | Unsupported |
| D1-06 targeted txn coordinator move | X | none | Unsupported |
| D1-07 global coordinator redistribution | N | S1 | Verified (`CoordinatorRehashContract`, real sidecar) |
| D1-08 topic recreate, new incarnation | N | `TopicIncarnationContract` | Verified for offsets and committed offsets on one partition (new topic id was already verified by `TopicsContract`); live-client recreate under traffic (D1.B07) is not exercised | Partial |
| D1-09 partition expansion | X | none (#90) | Unsupported |
| D1-10 atomic mutation or rejection | N | exists (typed refusals) | Exists |
| D1-11 topology snapshot | N | S3a | Verified locally: `state.read.topology` (brokers, named topics with identity and partition leaders, named group coordinators) through `TopologyContract`, leaders and coordinators agreeing with an unmodified Kafka client; no replica sets or in-sync replicas (kfake keeps none) |
| D1-12 stale metadata | W (timing only) | after S4 | NotStarted |
| D1-13 concurrent mutation ordering | N | S3a (documented, tested) | Verified locally: mutations are serialised in an order kestrel does not promise and each is accounted for (one of several creations of a topic wins, the rest already-exists; distinct creations all happen; concurrent leader moves all succeed and the epoch counts them), `TopologyContract` |

## D2 transport

| ID | Feas. | Slice | Status |
|---|---|---|---|
| D2-01 refuse connect | W | `ConnectionRule(Refuse)` (`fault.connection.refuse`): the next N accepted connections are reset at accept before any byte is read, `ConnectionClosed(REFUSED)`; contract on the real sidecar with a raw socket | Verified as close-at-accept (not ECONNREFUSED); broker-scoped selector refused; not projected on the remote host |
| D2-02 close at an event | W | exists for Produce/OffsetCommit | Exists |
| D2-03 reset versus close | W | `fault.<phase>.reset.api-0` (before-apply, after-apply) on Produce; `ResetConnection`; proven by the generic fault contracts and a client-socket test (RST, never a clean end of stream) | Verified for Produce; other APIs and `before-send` refused |
| D2-04 stop reading | W | `ConnectionRule(StopReading(releaseAfter))` (`fault.connection.stop-reading`): the broker reads nothing from the connection from accept, which stays open; released by the bound or the session close; raw-client contract on the real sidecar | Verified (bound or close release; no release on signal; no stall event; not projected on the remote host) |
| D2-05 suppress writes | W | exists (withhold) | Exists |
| D2-06 blackhole | W | `Blackhole(inputAfter, outputAfter, releaseAfter)` (`fault.connection.blackhole`): both directions stop at their boundaries | Verified on accepted connections only (a blackhole at 0,0 equals stop-reading); same limits as D2-04 |
| D2-07 / D2-08 stalls | W | `StallInput(afterBytes)` and `StallOutput(afterBytes)` (`fault.connection.stall-input`, `.stall-output`): bytes up to a declared byte boundary (mid-frame allowed), then held | Verified at byte boundaries (frame boundaries are the caller's arithmetic); same limits as D2-04 |
| D2-09 latency | W | `WithholdResponse(releaseAfter)` (`fault.before-send.withhold.api-N.bound`, Produce and OffsetCommit): the genuine response is delayed by at least the bound, the effect already applied; `HoldRequest(releaseAfter)` delays processing; `HoldContract` on the real sidecar asserts bounds, not order | Verified for Produce and OffsetCommit; per-connection or random latency, jitter and other APIs not built; not projected on the remote host |
| D2-10 timed release | W | `releaseAfter` on `HoldRequest`/`WithholdResponse`, cause `BOUND_EXPIRED`; an earlier explicit release or lost connection wins and the bound then changes nothing | Verified for Produce and OffsetCommit; not projected on the remote host (`ArmFault` has no bound) |
| D2-11 per-connection target | W | exists (#120) | Exists |
| D2-12 broker-scoped target | W | exists | Exists |

## D3 producers and transactions

| ID | Feas. | Slice | Status |
|---|---|---|---|
| D3-01 PID and epoch observation | N | exists (`ProducerIdentity`) | Exists |
| D3-02 / 03 / 04 sequence, dedup, out of order | N | S2 + S8 (oracle) | NotStarted |
| D3-05 `UNKNOWN_PRODUCER_ID` | W (before-apply error) | S2 | NotStarted (needs a Produce-level code 59 contract) |
| D3-06 epoch fencing | N (client driven) | S6 | NotStarted |
| D3-07 applied, ack lost | W | exists (ADR-0013) | Exists |
| D3-08 InitProducerId faults | N | S2f | Verified for the request fault (15, 51, `InitProducerIdFaultContract`; 31 withdrawn as unstable); epoch transitions are not witnessed | Partial |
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
| D4-16 protocol specific witness | N | S3b | Verified locally: `state.field.group-state.protocol` says classic or consumer, learned from the join requests the cluster saw (kfake does not say), and unknown for a group nobody joined; the epoch is then a generation or a member epoch | Verified |

## D5a response controls

| ID | Feas. | Slice | Status |
|---|---|---|---|
| D5a-01 / 02 typed errors and scopes | N | S2 (two APIs exist) | Partial |
| D5a-03 delay | W | S4 | NotStarted |
| D5a-04 / 05 suppress, hold, release | W | exists (C2) | Exists |
| D5a-06 throttle patching | X | none | Unsupported |
| D5a-07 stale metadata | W (timing) | after S4 | NotStarted |
| D5a-08 FindCoordinator rewriting | X | none | Unsupported |
| D5a-09 / 10 ListOffsets, Fetch errors | N | S2c | ListOffsets (3, 6, 29, `ListOffsetsFaultContract`) and Fetch (1, 6, 29, `FetchFaultContract`) verified for before-apply errors; after-apply, watermark and session faults not done | Partial |
| D5a-11 schema-aware patching | X now | none (#59) | Unsupported |
| D5a-12 provenance | W | exists | Exists |

## D5b log and state

| ID | Feas. | Slice | Status |
|---|---|---|---|
| D5b-01 / 04 record log witness | X | none (boundary recorded) | Unsupported |
| D5b-02 offsets (log start, HW, LSO) | N | exists (B4); S3 adds epoch | Partial |
| D5b-03 / 10 LSO, isolation | N | S6b: `state.field.partition-offsets.last-stable-offset` and `transaction.visibility.isolation` | Verified on kfake (the witness pins the LSO at an open transaction and releases it at commit or abort; read_committed ends at the LSO and read_uncommitted at the high watermark); not projected on the remote host (the field already travels in `PartitionOffsets`) |
| D5b-05 ListOffsets | N | S1 (contract) | NotStarted |
| D5b-06 offset out of range | N | S1 + `TopicIncarnationContract` | Verified: a real client reading below the advanced log start is told it is out of range (bites: it fails when the advance is a no-op) | Verified |
| D5b-07 truncation | X | none | Unsupported |
| D5b-08 log-start advance | N | S1 | Verified (`LogStartContract`, real sidecar) |
| D5b-09 fetch sessions | N | S2 | NotStarted |
| D5b-11 min-bytes, max-wait | N | client driven | NotStarted |
| D5b-12 leader epoch | N | S3a | Verified locally: `state.field.topology.leader-epoch` (kfake's partition epoch: how many times the partition changed leader), a leader move is a larger epoch |
| D5b-13 storage error injection | W | S2g | Partial: Fetch errors verified; append and storage-edge errors beyond the proven Produce set are not | Partial |
| D5b-14 snapshot guarantee | W | exists (at-least-frontier) | Exists |

## D6 protocol and security

| ID | Feas. | Slice | Status |
|---|---|---|---|
| D6-01 ApiVersions range | N | exists (ADR-0007) | Exists |
| D6-02 / 03 per-version applicability | N | S2 | NotStarted |
| D6-04 / 05 / 06 flexible headers, families, client matrix | N | S10 | NotStarted |
| D6-07 TLS endpoint (caller-supplied certificate) | N | S7a | Verified locally: `TlsContract` against the real sidecar with an unmodified Kafka client, frames observed and attributed under TLS (`docs/spikes/kfake-tls-frame-visibility.md`) |
| D6-08 certificate, trust, hostname and handshake failures | N | S7a | Partial: untrusted authority, wrong host, expired certificate and plaintext on a TLS endpoint are real client failures and never a pass; mutual TLS, protocol-version and cipher refusals and a server-side handshake fault rule are not provided |
| D6-09 SASL mechanisms | N | S7b | Verified locally: PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512 (`cluster.security.sasl.<mechanism>`) through `SecurityContract` with an unmodified Kafka client; no re-authentication, OAUTHBEARER or GSSAPI |
| D6-10 authentication failures | N | S7b | Verified locally: a wrong password or unknown user is answered SASL_AUTHENTICATION_FAILED and a mechanism no user has UNSUPPORTED_SASL_MECHANISM (the transport gives the answers kfake does not: it closes without a word and accepts any mechanism at the handshake); a client without SASL is closed and never served |
| D6-11 authorisation failures | N | S7b | Verified locally: `cluster.security.authorisation`, topic (29), group (30), transactional id (53) and cluster (31) denials, DENY over ALLOW, superuser bypass, through `SecurityContract` |
| D6-12 no credential leaks | W | S7b | Partial: no password or key in events, capability ids, specification and derived texts, error text or the sidecar output (`SecurityContract`, `TlsContract`, `SidecarSecretsTest`); the remote host does not carry security options yet |

## D7 evidence and oracles

| ID | Slice | Status |
|---|---|---|
| D7-01..04 request, response, rule, connection events | exists (ADR-0006) | Exists |
| D7-05 topology transitions | S1 / S3 | NotStarted |
| D7-06 witness provenance | exists (B4) | Exists |
| D7-07 attribution, unknown preserved | exists (ADR-0013) | Exists |
| D7-08 cursors, gap signals | exists on the host (`Cursors`), Java partial | Partial |
| D7-09 fault-applied oracle | exists | Exists |
| D7-10 counts, errors, order | S8 | Partial: observed order and "no error code in the run" verified (`TraceOraclesTest`, `TraceOracleRunnerTest`); request and response counts are covered by the S5 portable assertions | Partial |
| D7-11 recovery oracle | S8 | Verified in the domain and through the runner against the scripted double; not yet driven by a real client against kfake | Partial |
| D7-12 negative over a complete interval | S8 | Verified (`NeverObservedOracle`: complete trace, truncation and unreported errors never prove absence) | Verified |
| D7-13 state invariant oracle | S8 | NotStarted |
| D7-14 no-duplicate oracle | exists (needs log witness: Unsupported on kfake) | Partial |
| D7-15 group recovery oracle | S8 after S3 | NotStarted |
| D7-16 transaction visibility oracle | S8 after S6 | NotStarted |
| D7-17 insufficiency explicit | exists (`AssertionEvidenceException`) | Exists |
| D7-18 evidence export | S5 | NotStarted |

## D8 and D9 scenarios and remote runs

S5 (PR #190, merged) is **Proposed** (ADR-0017 "Decisions for review (D9 scenario runs)"): a status below is a status of that Proposed surface, not an acceptance.

| ID | Slice | Status |
|---|---|---|
| D8-01..04 definition, validation, ordered steps | S5 | Partial: a closed, schema-versioned definition with ordered steps `WaitFor`, `Arm`, `ReleaseHold`, validated without effect; typed parameters (D8-03) not built |
| D8-05..14 parallel, conditional, repeat, barrier, fragment, binding | S9 | NotStarted |
| D8-15 variants | exists (ADR-0007), not on the wire | Partial |
| D8-16 / 17 per-step results, composition | S9 | NotStarted |
| D8-18 cleanup on all terminal paths | exists (runner restore) | Exists |
| D8-19 definition provenance | S5 | NotStarted |
| D9-01 versioned portable typed schema | S5 | Verified (Proposed; C74, C83) |
| D9-02 side-effect-free validation | S5 | Verified (Proposed; C74; diagnostics are hints only) |
| D9-03 preflight against the backend | S5 | Verified (Proposed; C78, a run that ends UNSUPPORTED) |
| D9-04 stable run creation, ownership | S5 | Partial (Proposed; C75, C76; the owner is the principal, not a session) |
| D9-05 asynchronous start and lifecycle | S5 | Verified (Proposed; C75, C77) |
| D9-06 query status and step progress | S5 | Partial (state and bootstrap servers; no step progress) |
| D9-07 cancel with consistent cleanup | S5 | Verified (Proposed; C77) |
| D9-08 terminal outcome, assertions, evidence references | S5 | Partial (outcome and assertions; no evidence references) |
| D9-09 / 10 run event stream and replay | none | NotStarted (a run is read by polling `GetRun`) |
| D9-11 idempotent submission | S5 | Verified (Proposed; C76) |
| D9-12 / 13 isolation, ownership | exists (C73) for sessions | Partial |
| D9-14 / 15 typed errors, version rejection | S5 | Verified for runs (Proposed; C74, C80, C83) |
| D9-16 host failure semantics | exists (C71, C72) for sessions; a killed-host Go test for runs | Partial (no recorded terminal outcome survives a host) |
| D9-17 / 18 retention, limits for runs | S5 | Partial (never evicted, caps C80; no expiry, no stream limits) |
| D9-19 external barrier | S5 first cut | Partial (a single external signal, C75; no barriers) |
| D9-21 durable run recovery | none | Deferred (E) |

## D10

| ID | Slice | Status |
|---|---|---|
| D10a-01..05 client matrix | S10 | NotStarted |
| D10a-06 / 07 real-Kafka comparison and report | S10, depends on #26 | Blocked |
| D10a-09 ORKA regression | exists (G5) | Exists |
| D10b-01..03 manifest, shared contracts, refusal | exists (ADR-0004) | Exists |
| D10b-04 / 05 provenance, no fork | exists (ADR-0018) | Exists |
| D10b-07..09 robustness, stress, bounds | partial, each slice adds | Partial |
| D10b-12 witness authority | exists | Exists |
