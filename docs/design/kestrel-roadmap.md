# KESTREL development roadmap

**Status:** working plan (v4), not a decision record. Nothing here changes an accepted ADR. [ADR-0015](../adr/0015-fault-model.md) was accepted at G1 (#119). [ADR-0016](../adr/0016-resource-model.md) and [ADR-0017](../adr/0017-remote-control-api.md) were **accepted as the foundation** at the G2 review of 2026-11-19 (see "G2: the API design" below); the remote surfaces for faults, holds, witnesses, topology and scenario execution, and the minimum releasable profile, remain **Proposed**. Sections of this plan written before those decisions are historical where they say otherwise.

**Basis:** every open issue on `goodlabs-studio/kestrel-kafka` at `main` 70e75de (40 issues), read in full with its comments and checked against the code and ADRs (backlog reconciliation A0). A claim marked *verified* was checked against `main`; everything else is the reading of the issue text.

**Not yet available:** the normative policy documents (`API_DESIGN.md`, `DEVELOPMENT_METHOD.md`, `PROJECT_PRINCIPLES.md`, `ARCHITECTURE.md` of the design project) were not supplied to the repository when this plan was written. They are now imported in [docs/policy/](../policy/), and the second G2 review was made against them. This plan does not substitute for them.

## 1. Execution model

| Activity | Who decides |
|---|---|
| Architectural contracts: gates G1 to G3, G5, G6, and compatibility choices inside G2 | A human |
| Implementation inside approved contracts | The agent, autonomously |
| Verification and code review | Mandatory; reviewer agents may prepare it |
| Merge | The repository's normal review policy. Passing a gate is not blanket approval for later changes |
| Escalation | Required for a material compatibility risk, a conflict with an accepted ADR, or a contract that proves unimplementable |

- **A work unit (WU)** is one complete, independently verifiable behaviour, written BDD-first (Given/When/Then, red before green), with its Java contract, backend contract, remote projection where the capability is exposed remotely, and the ADR/README/AGENTS updates. A WU merges as one or more PRs; the PR count is not a goal.
- **Verification rule.** Every behavioural capability is verified at its highest meaningful consumer boundary. Real Kafka clients are used where behaviour is externally observable, and real-Kafka comparison wherever semantic equivalence to Kafka is claimed. Documentation, packaging and internal-contract work does not need a client.
- **Capability rule.** Nothing is advertised without a registered, passing contract (ADR-0004). A capability that kfake cannot provide is `Unsupported` with a recorded decision, never simulated.
- **Semantic equivalence rule.** The Java and remote surfaces must be *semantically* equivalent, not literally so. A remote identifier need not be a one-to-one image of a Java object. What must match, per shared behavioural contract, is the observable outcome kind, the lifecycle end state and the failure kind; message shape is never compared. Extra remote states (for example `pending`) are allowed only when documented as additional states, not as divergent outcomes.
- **Dependencies** are prerequisites. Without duration estimates this document does not claim a scheduling critical path.

## 2. Review gates

| Gate | Decides | Follows |
|---|---|---|
| **G1** | Fault model (ADR-0015), including the hold-resolution rules | A1 |
| **G2** | The coherent Java and remote API design and the minimum releasable profile | A2 |
| **G3** | kfake strategy, in particular whether a fork is maintained | A3 |
| **G4** | Automated integration acceptance of the remote execution path (section 6) | B5 |
| **G5** | ORKA integration with no ORKA concept in a production module | C4 |
| **G6** | Release acceptance of the minimum releasable profile | E2 |

G4 is a CI gate, not a meeting: it passes when the automated suite defined in section 6 is green on `linux-amd64` in CI. A person reviews the suite's definition at G2, not each run.

**Gate status (2026-11-20).** **G4: accepted.** **G5: accepted for the optional ORKA shadow integration** (section 4, C4; the scope limits are listed there). G1 to G3 and G6 are as before. Accepting G4 or G5 accepts those gates only; the Proposed API surfaces stay Proposed (see the notes in section 6 and under C4).

## 3. Minimum releasable capability profile (MRCP, still proposed: G2 did not accept it)

Defined by observable capabilities and the automated acceptance that proves each. The last column is the release commitment: **must work** means the release is not made without it; **works or recorded `Unsupported`** is a different commitment, a documented boundary that is delivered by the refusal, not by the behaviour. A capability the backend cannot provide is **refused as `Unsupported` and recorded**, and the release scope states that explicitly. Nothing outside this table blocks the first release; everything else is added later without moving the release target.

| # | Observable capability | Acceptance (automated, against the real sidecar unless stated) | Work | Release commitment |
|---|---|---|---|---|
| M1 | A consumer opens a cluster with explicit bind and advertised endpoints, and an unmodified Kafka client reaches it | Existing endpoint and consumer-acceptance suites stay green; the pinned-artifact path (M9) runs the same | done, A4 | Must work |
| M2 | Typed observation of requests, responses, faults and connections, distinguishing a live prefix from a completed trace; absent stays absent | `ObservationContract` and the remote equivalent; a completed trace is the only thing that supports "never" | done; remote in B1 | Must work |
| M3 | Faults armed before eligible traffic: error answers before apply, loss of the acknowledgment of an applied Produce (labelled experimental until D10a), and typed errors on OffsetCommit and coordinator requests | Backend contracts with a negative control; a real client observes the effect; the log read, not the fault event, proves applied-or-not | C1 | Must work (acknowledgment loss ships labelled experimental until D10a) |
| M4 | A fault handle: bounded wait until fired, hit counts, reset leaving nothing armed, bounded cleanup on cancel | Contract: wait succeeds when the event preceded the call; no handle growth over repeated runs; no stranded callbacks | B3 | Must work |
| M5 | Independent state witnesses: committed offsets per group, partition offsets and the log, each with a frontier relative to the trace; unsupported reads fail with `CapabilityMissing` | Contract per witness; a witness is never inferred from an event | B4 | Must work for the committed-offset and log witnesses |
| M6 | Request hold before apply with discard on loss of the SUT's data-plane connection, and response holds | Contracts on Produce first, with the witnesses of M5; where kfake cannot provide a hold, `Unsupported` with an ADR record. The release scope states which | C2 | Works, or ships as a recorded `Unsupported` boundary; the release scope says which |
| M7 | A non-JVM consumer, with no KESTREL source tree: open, observe, arm, wait, read a witness, close, with the seven `ScenarioOutcome` kinds preserved | The G4 suite (section 6) | B1, B5 | Must work |
| M8 | Topology: add and remove a broker, reachability from a container network, loopback-only control plane | Docker-network witness with two clients; loopback regression test | C3 | Must work (broker add and remove, Docker reachability); controller election and restarts stay `Unsupported` |
| M9 | Pinned consumption: the consumer fetches by version and checksum, with no Go toolchain | Negative tests: corrupted archive, missing platform artifact, missing JRE each fail before any scenario | A4 | Must work |
| M10 | Outcome honesty over both surfaces: only `Passed` is a pass, and an unrecognised outcome or event is never read as a pass | Shared contract suite in Java and Go | A2, B1 | Must work |

**Status of the profile and of M8.** The MRCP stays **proposed**: the G2 review of 2026-11-19 accepted a foundation, not this profile. M8's Docker reachability is checked by a dedicated CI job, `docker-witness` (`build.yml`, ubuntu), which runs `:kestrel-tests:kfake-backend:dockerWitness` (`DockerReachabilityWitness`). It stays out of `build` on purpose: it needs a Docker daemon and fails, never skips, without one. M8 is therefore CI-checked on `linux-amd64` only, not a required check until the job has proved stable, and the profile itself stays proposed.

**Not in the profile** (post-release unless G2 decides otherwise): D1 to D10b, B6 (shared host) unless the first release requires it. The "required hardening" D10a is in the profile only for lifting the *experimental* label of M3's acknowledgment loss; without it M3 ships with that label.

## 4. Work units

Prerequisite notation: a WU starts when its prerequisites are accepted or merged. "Gate" means the human decision. Entries marked **(R)** were added or changed by backlog reconciliation.

### Milestone A: approve the foundations

| WU | Scope | Issues | Prerequisites |
|---|---|---|---|
| **A0** Backlog reconciliation | Done as a read-only pass (section 7). Remaining: post the amendments of section 8 to the issues, after review | closes none | none |
| **A1** Fault model (**done**: amendments PR #148, ADR-0015 accepted PR #153) | Accept ADR-0015 after six text-only amendments (section 5, G1). [#145](https://github.com/goodlabs-studio/kestrel-kafka/pull/145) is already merged as *Proposed* text | #119 | none; gate **G1** |
| **A2** Coherent API design (foundation accepted at G2, PR #163; drafts PRs #161 and #137) | One reviewed design of both surfaces, checked against the normative policies. Includes the result and failure mapping, execution identity and idempotency scope, the Java/remote semantic-equivalence table, the ADR-0012 and ADR-0006 amendments (witnesses, hold events, three evidence kinds), compatibility verification, and the `ScenarioResult` resolution shape (section 5) | #130, #131, #132, #133, #134 | policies imported; ADR-0015 accepted or its clauses marked pending; gate **G2** |
| **A3** kfake strategy | Routing policy approved (G3, section 5); ADR-0018 is drafted and merged as **Proposed** (PR #149), and its routes 5, 5b and 8 are implemented by C2. Per-limitation decision (upstream, fork, wrapper, alternative backend) with a pinning and canary policy. A fork or upstream proposal is outward-facing and needs separate approval | #121 | gate **G3** |
| **A4** ORKA evidence and pinned consumption **(R)** (pinned consumption **implemented and merged**, PR #151; the spike findings are PR #123) | The spike findings are *verified* already on `main` (PR #123, commits 564439b and 3d6bb1d are ancestors), so there is nothing to push. Remaining: refresh the issue text, check the ORKA-repository fixture branch from that repository, record the #122 decision (ADR-0008 update), the checksum-pinned consumption stand-in with its negatives, and the pin procedure | #118, #122 | none |

### Milestone B: prove the execution foundations

B0, B1 to B4 can run in parallel once their prerequisites hold.

| WU | Scope | Issues | Prerequisites |
|---|---|---|---|
| **B0** Typed backend errors **(R)** (**implemented and merged**, PR #164; ordered before B1 as decided at G2) | Implement the additive error kinds of the #134 design in the Java adapter and protocol, so the remote host does not inherit `TransportFailure` for not-found, already-exists and invalid-argument. Needs a decision whether this precedes B1 or remote failure fidelity is explicitly deferred (G2) | #134 (implementation, tracked in #160) | A2 |
| **B1** Remote walking skeleton *(implemented and merged, PR #166: handle await and finisher, `kestrel-host`, the shared Java and Go contract suite, the pinned Go run, JUnit injection; see ADR-0017)* | `kestrel-host` in child-process mode, a minimal versioned gRPC namespace (open cluster, endpoints, observation stream, await, trace finisher, close) with idempotency keys and `Operation.Get`, generated Go bindings, and the Go test of section 6 against the **pinned** artifacts. Also the JUnit adapter injection of a `ClusterHandle`, and the ADR-0014 amendment that the trace finisher requires (a handle today "completes no trace") | #54 (stage 1, partial), #143 (partial) | A2, A4; B0 if G2 orders it |
| **B2** Connection identity **(R)** (**implemented and merged**, PR #155) | Guarantees G1 to G6 (section 5): a session-scoped connection id minted by the transport wrapper, a recorded immutable request binding, loss signal, frame lifecycle, and the stated ApiVersions/Metadata limit. Delivered through the `ListenFn` wrapper **without waiting for A3**. Only a kfake-side request-lifecycle id (removing fingerprint attribution altogether) depends on G3 and is transferred to #121 and #7 | #120 | A1 |
| **B3** Fault lifecycle (**implemented and merged, PR #157**: `FaultLifecycle`, `FaultHandle`, `FaultWait` and `DisarmReport` on `ClusterHandle.faultLifecycle()`, the runner's outcome mapping and `ResetCluster` removed, #68; the remote projection is B5) | Handles with bounded `WaitFired` (replaying from the arming cursor), hit counts, reset leaving nothing armed, bounded cleanup, typed release handle. Decide implement-or-remove `ResetCluster`. Decide what the runner does when a scenario arms a rule against a request it already awaited (the remaining part of #13: a defined `Invalid`, not a test that documents a limit). **Outcome mapping decided (review of 2026-11-19), to be recorded in ADR-0004 and ADR-0012 by this WU before it is implemented:** a required fault that never matches by the end of a complete trace is `Invalid` (an unexercised scenario); a supported fault that matches but cannot execute as promised is `InfrastructureError`; a fault that executes but whose recovery assertions fail is `Failed`. Existing deadline and cancellation precedence is preserved. Retitle or split #68, because composition is deferred by ADR-0015 | #68, #13 | A1 |
| **B4** Evidence witnesses and first oracles (**implemented and merged, PR #167** (which also accepted the #133 amendments): committed offsets, partition offsets and the at-least-frontier guarantee are advertised by kfake; the log witness exists for the doubles and is refused by kfake, so the no-loss and duplicate oracles are `Unsupported` on kfake until it can read the log; Produce `acks` recorded as not needed; protocol version 2; B4b is implemented and merged, see below) | `state.inspection`: committed offsets per group (`present`, `unsupported`, `unavailable`, with a frontier), partition offsets and the log, an OffsetFetch observation kept separate and weaker, Produce `acks` or a recorded decision that it is not needed. First oracle slice (no loss, no unjustified duplicates, fault effectiveness) with a `WorkloadDriver`. Needs an ADR-0010 protocol version bump and the accepted ADR-0012/0006 amendment, because a state read needs an open session and the runner closes the session before assertions | #62, #69 (partial), #143 (partial) | A2 (the amendment) |
| **B4b** Remote projection of B4 (**implemented and merged, PR #168; Proposed**: `ClusterHandle.state()`, `State.ReadState` and `StateWitness` in `kestrel.remote.v1`, rows C24 to C34 in the Java and Go suites and the pinned run; open choices in ADR-0017 "Decisions for review (B4b)") | Expose B4 through the host and validate it from Go | none | B1, B4 |
| **B5** Integration check (**implemented and merged, PR #170; Proposed**: the `Faults` service of `kestrel.remote.v1` as the remote projection of the B3 lifecycle, rows C35 to C55 in the Java and Go suites and the pinned run, end to end against the real sidecar with an unmodified client; open choices in ADR-0017 "Decisions for review (B5)"; what is **not** done: the Python suite, reading the log, remote oracles, holds and remote scenario execution, so G4 was not claimed at that point; it was accepted on 2026-11-20 without the Python suite, see section 6) | A remote client, through the host, against the real sidecar and an unmodified Kafka client: arms a fault, waits for it to fire, reads a witness, and observes the effect, **including the remote fault lifecycle** (arm, wait-fired, release or disarm, reset, cancellation and cleanup, with typed outcomes). Executes the suite of section 6 | none | B1, B3, B4b |
| **B6** Shared host | Deferred. Built to the semantics A2 approves; required before G6 only if the MRCP includes it | none | B1 |

### Milestone C: ORKA capability

| WU | Scope | Issues | Prerequisites |
|---|---|---|---|
| **C1** Matching and error injection (**implemented and merged, PR #171**: OffsetCommit entities and group matching, typed before-apply errors 12, 15, 16, 29, 30, earliest-armed precedence pinned, the `acks=0` change with ADR-0011 amended; coordinator keys, other APIs, partial failure and the after-apply answer are not done; see ADR-0011 "Decisions for review (C1)") | Matching and entity extraction beyond Produce (OffsetCommit group and topic, coordinator keys), typed errors, deterministic earliest-armed precedence, the `acks=0` refusal with its ADR-0011 amendment. Multi-broker witnesses are deferred until C3 unless scoped to a single broker | #56 (genuine `UNKNOWN_PRODUCER_ID` transfers to #63) | A1, B3 |
| **C2** Holds (**implemented and merged, PR #172**: `HoldRequest` and `WithholdResponse` for Produce and OffsetCommit, release on signal, `RequestHoldResolved`, `ResponseWithheld`, `ResponseReleased`, the typed release and a `ReleaseHold` step, `HoldContract` against a flawed double, the protocol and the real sidecar; not done: release after a bound and other APIs. **The remote hold surface (C2b) is implemented and merged, PR #173; Proposed**: the hold actions, `ReleaseHold`, the `RESOLVED` wait and the three hold events in `kestrel.remote.v1`, rows C56 to C70 in the Java and Go suites and the pinned run; see ADR-0017 "Decisions for review (C2b)") | One lifecycle for request holds (before apply, discard on loss of the SUT's data-plane connection) and response holds (the effect is never undone). `RequestHoldResolved` and `ResponseWithheld/Released`. Needs the B2 guarantees. **#125's body also needs #56 (OffsetCommit extraction) and #62 (the "offset did not advance" claim)** | #125, #58, #143 (completes) | A1, B2, B3, B4b, C1; G3 for kfake feasibility |
| **C3** Topology (**implemented and merged**, PR #154; the `docker-witness` CI job followed in PR #176) | Docker-network reachability witness with two clients, generic topology contracts; items already handed to #90 and #91 recorded. Can run any time after A4 | #55 | A4 |
| **C4** ORKA acceptance (**G5 accepted 2026-11-20 for the optional shadow integration**) | The spike's idempotent-retry test through the pinned artifacts and the remote surface, in shadow mode, with a negative control and a focused real-Kafka comparison. Done in the ORKA repository `goodlabs-studio/orka-lite-protocol-tests` (PRs #34, #35 and #38 merged into its `kestrel-integration` branch), pinned to KESTREL `main` at f2d72dd (archive `0.1.0-pin.c4b`, sha256 `6beceda9d314ee308b89b7aba76339614d634df7fa01540827547e897f234b34`): the idempotent-retry shadow test with 3 KESTREL and 2 real-Kafka negative controls, and a real-Kafka 3.7.0 comparison. **Scope limits:** the Docker runs were agent-reported on Windows only; the proxy image is local and unpushed, with no registry digest; the pin archive is not permanently hosted (#122); no parity or conformance with Kafka is claimed (#26 stays open); ORKA's own `main` does not yet take the branch. G5 accepts the optional shadow integration with no ORKA concept in a KESTREL production module; it does not accept the Proposed remote surfaces it uses | none | B5, C1, C2, C3 |

### Milestone D: general capabilities (post-profile unless G2 says otherwise)

| WU | Scope | Issues | Prerequisites |
|---|---|---|---|
| **D5a** Response patching **(R)** | Typed patches at the before-send phase. Moved ahead of D3 and D4, which depend on it | #59 | C1, C2 |
| **D1** Atomic mutations | Leader and coordinator moves, topic recreate. Atomicity is verified per capability and routed by A3 | #57 | C1, C2, B4, A3 |
| **D2** Transport faults | Crash, blackhole, fragmentation, stalled reads | #60 | B2, B3, D10a |
| **D3** Producer identity and transactions | Includes the broker-induced `UNKNOWN_PRODUCER_ID` criterion | #63 | C1, C2, B4, D5a, D1 |
| **D4** Groups and coordinators | Delayed responses, static fencing. A coordinator move may be `Unsupported` | #64 | C1, C2, D1, D5a, B4 |
| **D5b** Fetch and storage control | Replica routing, storage-edge controls. Partition expansion transfers to #90 | #65 | D5a |
| **D6** Versions then security | #66 first. #67 only by an explicit criterion-by-criterion decision (maintainer-agreed, as #55's precedent) | #66, #67 | C1 |
| **D7** Full oracle catalogue | Remaining oracles and direct-Kafka baselines; the non-JVM evidence-format criterion transfers to #144 | #69 | B4, C2 |
| **D8** Composition and variant evidence | Fragments, per-candidate verdicts and profile evidence in the result. A new ADR is required first, and it must say it is not the "composition" of ADR-0015 | #93, #33 | A2 (result shape), B4, C4 |
| **D9** Remote scenario execution (ADR only; **first cut implemented, Proposed**: the `Scenarios` service of `kestrel.remote.v1`, a closed versioned definition, two portable protocol assertions, a run as a resource with an immutable outcome, the external workload signal and cancellation, rows C74 to C83; open choices in ADR-0017 "Decisions for review (D9 scenario runs)"; **not done**: the run observation stream, durable recovery, parallel and conditional steps, parameters, `Mutate` and `Witness` steps, evidence assertions) | Scenario definition, workload coordination, portable assertions. Owns #133's remote-coordination text; #133 keeps the amendments | #144 | C4, D8 |
| **D10a** Second-client hardening | A second independent Kafka client passes the ADR-0013 after-apply contracts (none does today). Lifts the *experimental* status | #7 (bullet 2) | A3 |
| **D10b** Optional kfake limits | Out-of-band partition expansion, controller election, unavailable brokers and restarts, or a recorded `Unsupported` | #90, #91 | A3 |

### Milestone E: harden and release

| WU | Scope | Issues | Prerequisites |
|---|---|---|---|
| **E1** Distribution hygiene | The package-classification check with a single home for the designated public-package list (shared by the architecture tests and `verifyDistribution`); close #31 and #113 with their follow-ups listed (SBOM, attestation, API compatibility check, release rehearsal). **Status:** #114 implemented and merged (PR #177); closure notes for #113 and #31 are prepared there and the issues stay open until the maintainer closes them | #114, #113, #31 | none |
| **E2** Release acceptance | Real-Kafka matrix for the MRCP, the platform decision, out-of-process consumer path, stage 2 of #54 (second client, parallel runs, no leaks), `kestrel-host` verification entries; B6 if in the MRCP | #26, #32, #54, #53 | MRCP delivered; gate **G6** |

## 5. Decisions and contracts requiring human approval

### G1: accept ADR-0015 (recommended: with amendments)

Evidence: the A1 review. The core model is consistent with ADR-0003, 0004, 0005, 0006, 0011 and 0013. The one non-additive change, `ReturnError` on a request with no response, is declared and owned by #56. The hold-resolution rules of open question 8 (from #145) are not integrated into the normative sections, so accepting as-is would make them binding while the matrix and the issue-change table do not mention them.

Amendments A-1 to A-6 (text only, one PR):

1. Promote open question 8 into the decision: a request-hold subsection, a `RequestHoldResolved` row in the event section, a matrix row, a "Changes it needs" line and a #125 row.
2. Complete the resolution rules: the full racer set (explicit release, connection loss, session close, timer expiry, scenario cancel or deadline), the terminal states (`Released` or `Discarded(cause)`), a repeated release returning the established result, the linearisation point (one atomic compare-and-set on the hold state), event order, and typed not-found for an unknown hold. Extend the terminal-result model to response holds.
3. State the B2 guarantees as requirements of `HoldRequest`.
4. Move already-settled open questions (2, 4, 6) into the decision text and give the capability-id spelling or say the first implementing issue fixes it.
5. Settle open question 3: the earliest-armed rule wins, which is the order ADR-0011 calls "first to match".
6. Fix the contradictions: one notion of response withholding plus one of request holds with a shared release vocabulary; whether `closeAfter=false` is advertised after apply; the `ConnectionClosed` and `FaultApplied` relation for a discarded hold; #60 and #58 overlap; #68's title.

Acceptance flips the decision status only. The implementation status stays *Planned*.

**B2 guarantees for C2 (proposed text for #120 and ADR-0015):**

- **G1 identity.** A session-scoped opaque connection id, minted by the transport wrapper at accept, never reused in the session, carried on `RequestObserved`, `ResponseWritten` and `ConnectionClosed`. Absent stays absent.
- **G2 binding.** A request has a binding iff exactly one candidate held its byte-identical oldest frame. The binding is immutable and recorded. Otherwise there is none.
- **G3 hold fail-closed.** `HoldRequest` executes only on a bound request. It is not advertised for ApiVersions or Metadata, whose binding is unknown by design.
- **G4 loss signal.** For every connection, one closed signal for any cause, within a stated bound, whether or not kfake is reading. Only a definitive close discards a hold.
- **G5 frame lifecycle.** Terminal hold resolution and transport-frame retirement are different things. A held request's frame stays outstanding while it is held. When a hold is **released**, the frame **stays** the oldest unanswered frame of its connection until the response is written or the connection ends, because the transport uses it to attribute `ResponseWritten` (`adapter/cluster/transport.go`, `answered`). When a hold is **discarded** the request will never be answered, so its bookkeeping is retired at once and safely; it is then neither a candidate nor an orphan. Ambiguity with a later identical request still fails closed (a documented limit, never a guess).
- **G6 tolerance.** The ApiVersions and Metadata tolerance stays. Removing fingerprinting altogether needs an upstream request-lifecycle id (#121, #7).

Risks this closes: a held frame otherwise stays "oldest unanswered" and a byte-identical request after a restart (the W20 shape) would fail the session closed.

### G2: the API design

**Decided at the G2 review of 2026-11-19, narrowly.** The foundation was accepted, the whole surface was not. Per [API_DESIGN.md](../policy/API_DESIGN.md) (review the whole surface, then slice) nothing accepted calls the result a coherent Java and remote API.

Accepted as the foundation:

1. **ADR-0016 sections 1 to 8** and **ADR-0017 sections 1 to 7**: Java owns execution semantics and the remote API maps to the same engine; a new versioned gRPC consumer API separate from the backend control protocol; the Java `kestrel-host`, child mode by default (shared mode supported but built later, B6); attachment-based authorisation with bearer credentials, the child-mode bootstrap through a provisioned principal; retries by client idempotency key, a retained operation record and `Operation.Get`, with refusal instead of unsafe replay (with the documented v1 limits ADR-0017 states: the lifetime session-creation cap, and shared-mode provisioning and TLS deferred); shared semantic acceptance contracts exercised through Java, Go and Python bindings.
2. **The tiered unknown-item rule** replaces ADR-0017's "an unknown received event is ignorable": informational events are ignored but counted and preserved (a "never" claim over a trace with unrecognised events is undecided); subscription-ending signals, terminal states, outcome kinds and error kinds fail closed; an unsupported requested action is refused before any change; the client states required features and the host refuses unknown ones.
3. **The B1 schema sketch** must include the session credential verifier (fixed in [remote-b1-slice-sketch.md](remote-b1-slice-sketch.md)); the sketch itself is not accepted as a schema.
4. **`BackendError.Unresolved`** for effect-unknown mutations; the Java handle refuses conflicting mutations after it until reconciled or session end; an admitted run's `InvalidArgument` defaults to `InfrastructureError` unless KESTREL can establish that the scenario itself is invalid.
5. **ADR-0014's amendment** (one canonical await with a sealed result, a finisher that subscribes from sequence 1 before closing so close-before-drain is kept, thread-safety and callback-executor rules, `Closed` semantics, the refinement of "adds no semantics") is promoted into the ADR.
6. **ADR-0010** gains the additive error kinds of [java-remote-mapping.md](java-remote-mapping.md); the protocol stays v1.
7. The **data-plane connection id** row and the **hold-state** and **evidence-taxonomy** reconciliations are decisions in ADR-0016, as they now match accepted ADR-0015 section 3a, ADR-0015 section 6 and the connection identity of ADR-0006 (#120).
8. **Pre-1.0 compatibility policy (#132):** keep `ClusterMutationPort.execute` and add a separately named result-returning operation; default methods throwing `CapabilityMissing`; successor types; added record components are listed pre-1.0 breaks.
9. **The MRCP stays proposed** (the Docker witness of M8 has a dedicated CI job, `docker-witness`, which is not part of `build`; the profile was not accepted by G2).

Not accepted, and out of scope until a sketch is reviewed: everything remote about faults, holds, witnesses, topology and scenario execution; any schema; the semantic-equivalence table and its owner (mapping document, section 4); the `ScenarioResult` resolution shape below. G2 says nothing about #54's first acceptance criterion, which depends on #144.

Status of the five blocking gaps of the provisional A2 review: (1) ADR-0015 as a baseline: **closed**, ADR-0015 is accepted. (2) The outcome and failure mapping and the rule that an unrecognised item never reads as a pass: **closed for the foundation** (mapping document, sections 1, 2.1 and 3, as decided above). (3) The idempotency scope and retention of an **execution**: **open**, owned by remote scenario execution (#144); this plan assumes it is deferred there, which the review did not state. (4) Typed backend errors (#134) before the host: the kinds are decided; **the order of B0 against B1 is still open**. (5) The effect-unknown mapping: **closed** (`BackendError.Unresolved`).

Follow-up decisions (review of the G2 foundation PR, 2026-11-19): **(a)** the **lifetime session-creation cap** is accepted for v1, but its numeric value (10,000 in the design record) is **not normative**: the host advertises its configured limit and returns `resource-exhausted` instead of recycling identities. **(b)** Execution identity and idempotency scope is **partially deferred to #144**: session operations and creation are settled; scenario-execution identity, retention and idempotency stay open. **(c)** The **B1 schema sketch stays Proposed**; the initial `.proto` is approved as part of the B1 implementation PR, built from the accepted semantic model, with the consumer contracts demonstrated before merge. **(d)** **Semantic-equivalence ownership:** a shared consumer-contract test suite is the authoritative executable specification, with `docs/design/java-remote-mapping.md` as the maintained human-readable mapping; Java, Go and Python conformance tests reference the same scenario identifiers; the initial implementation belongs with B1. **(e)** **Message tiers:** every new enum, oneof member and message that affects compatibility has a documented tier; B1 adds schema review checks and negative compatibility tests (a Tier 1 unknown observation preserves trace uncertainty, a Tier 2 unknown terminal item fails closed, a Tier 3 unsupported request is rejected before any mutation). **(f)** B0 (typed backend errors) goes before the host; B1 then begins without another G2 gate.

Still open after G2: the outcome of the informational binary-compatibility check (japicmp) of #132, to be required when the corresponding binary-compatibility changes are implemented; the Java reconciliation mechanism after `Unresolved`.

The original review record follows for history.

Evidence: the provisional A2 review, **checked only against the in-repo principles and the accepted ADRs**.

Recommendation (as made): accept ADR-0016 and ADR-0017 sections 1 to 6 as the foundation, on condition that blocking gaps B1 to B5 below are closed or recorded as deferred with an owner. Do not accept the whole as a "coherent Java and remote API": the fault lifecycle, evidence on the wire and result shape are not yet designed. The decision above accepts sections 1 to 7 of ADR-0017.

Blocking gaps:

1. ADR-0016 treats ADR-0015 as a baseline. The decision record must say which clauses are accepted without it (everything except hold, release and fault-lifecycle language).
2. No normative mapping of the seven outcome kinds and the failure kinds across the wire, and no rule that an unrecognised outcome or event never reads as a pass.
3. The idempotency scope and retention of an execution are undefined.
4. Typed backend errors (#134) are design-only and the Java adapter collapses several failures. Order #134's implementation (B0) before the host, or defer remote failure fidelity explicitly.
5. A synchronous Java mutation has no defined equivalent of the remote `unresolved` state.

Decisions for you at G2:

1. Accept narrowly (recommended) or as a whole.
2. Are the outcome mapping (gap 2) and the `unresolved` mapping (gap 5) required before acceptance, or follow-ons with an owner.
3. Pre-1.0 policy for #143: break `ClusterMutationPort.execute` and remove `ResetCluster` now, or keep `execute` and add a separately named result-returning operation (recommended, default methods throwing `CapabilityMissing`).
4. Run an informational binary-compatibility check (japicmp) against `main` to verify #132's register, which is entirely unverified.
5. Execution identity and idempotency scope; the order of #134 against the host.
6. Accept the documented v1 limits (lifetime session-creation cap, shared-mode provisioning and TLS deferred).
7. Make semantic equivalence (section 1) a stated acceptance test, and name the owner of the Java-to-remote mapping table.
8. Confirm G2 says nothing about #54's first criterion.
9. Confirm the MRCP (section 3).

Proposed result shape for #33 and #93 (design, not a signature): keep `ScenarioResult`'s constructor and accessors, add an optional **resolution** value beside the outcome: the selected variant, one verdict per candidate (applicable, excluded, indeterminate, never defaulted) with the requirement that excluded it, the profile evidence (declared and the backend's promise, or a stable reference with its registry source), premise verdicts when checked, and trace evidence (completeness, frontier, scope). Absent means not evaluated. `VariantSelection` stays as a derived view. It must be a record or class, never a new sealed variant of `ScenarioOutcome`. Remotely it is an additive message beside a oneof over the seven kinds.

### G3: kfake strategy

The routing policy was decided on 2026-11-19 (below) and ADR-0018 was drafted as Proposed (PR #149). Open work: #121 is wholly open. The decisions it must make, per limitation: after-apply acknowledgment (#7), connection identity and request-lifecycle callback (#120, only the kfake-side part), hold and response-retention mechanisms (#58, #125), request-triggered mutation atomicity (#57), partition expansion (#90), controller election and broker unavailability (#91). Add hold rows, which #121's table lacks.

### Decisions recorded (review of 2026-11-19)

| Gate or item | Decision |
|---|---|
| **G1** | Accept ADR-0015, including discard on connection loss, **after** the frame-lifecycle wording of section 3a is corrected: hold resolution and transport-frame retirement are distinguished (a released hold's frame stays until its response is handled or the connection ends; a discarded hold's bookkeeping is retired safely). The acceptance is a separate change after the amendments PR. `acks=0` behaviour is preserved until #56 implements the approved change and amends ADR-0011. |
| **G2** | **Foundation accepted, narrowly, at the review of 2026-11-19** (items 1 to 9 of "G2: the API design"). The whole surface is **not** accepted as a coherent Java and remote API; remote faults, holds, witnesses, topology and scenario execution stay Proposed until their sketches are reviewed. The policies were imported and the review made against them. Earlier text here, "Not passed", is superseded. |
| **G3** | Approve the routing policy: capability-specific routes, keep the existing wrapper where proven, **no maintained fork now** (any fork is approved separately). Unverified holds stay unsupported. Both the non-blocking request-hold test and the connection-loss detection test are required before `HoldRequest` is advertised. An eight-week upstream-response window is set for any upstream proposal. |
| **#122** | Revised for GitHub Free (review of 2026-11-19): **defer the private Maven repository** (the pin archive already holds a complete staged Maven repository and consumption is verified; this avoids the 500 MB package storage and monthly transfer quotas). Store permanent pin archives as **GitHub Release assets in a separate private repository** (not Actions artifacts, which expire and share the 500 MB allowance with packages, and not committed binaries); consumers download with an authorised credential and verify the recorded SHA-256 (the default `GITHUB_TOKEN` of another repository does not grant access to a different private repository). Keep pin publishing separate from the public release pipeline, manually authorised, and do not depend on paid features: GitHub Free private repositories have no deployment environments with required reviewers or secrets and no protected branches or required reviews. Building it needs its own approval. |

### Other decisions surfaced by reconciliation

| Decision | Recommendation |
|---|---|
| #26 scope. Narrowing the matrix to the MRCP contradicts the issue's "scope not weakened" and the pending gate `real-kafka-conformance` | Keep #26's scope and the waivable gate; record the MRCP as the first matrix slice and carry the rest forward in writing |
| #67 (TLS, SASL, ACL) | Close as a decided `Unsupported` only criterion by criterion with a maintainer-agreed narrowing; nothing exists today |
| #113: the disposable-repository rehearsal cannot run here | Close #113 and move the rehearsal to the first-release checklist, as a pending gate if it must block |
| #7 does not close as written (no second client passes the contracts) | Split: D10a closes the qualification bullet; the upstream proposal moves to #121's outcome |
| #68: ineffective fault in the outcome taxonomy | **Decided** at the review of 2026-11-19 (see B3): never matched on a complete trace is `Invalid`; matched but cannot execute is `InfrastructureError`; executes but recovery fails is `Failed`. Recorded in ADR-0004 and ADR-0012 by the B3 change (PR #157), which still needs its own review |
| Ordering of #134's implementation (B0) | Before B1 (recommended), otherwise defer failure fidelity in writing |

## 6. G4: automated integration acceptance

A CI job, `remote-integration-acceptance`, on `linux-amd64`, using only the pinned artifacts, with no KESTREL source tree and no Go toolchain for the sidecar in the consumer step. It fails the build, and G4 is passed when it is green. Each item is an automated assertion:

1. A Go test starts `kestrel-host` (child mode), opens a cluster with explicit endpoints and reaches it with an unmodified Kafka client.
2. The client's produce is observed through the remote stream with typed, never-defaulted fields; a live prefix is distinguishable from a completed trace.
3. A fault is armed before the traffic, the client observes the effect, and a bounded wait returns when the fault has fired, including when it fired before the wait was issued.
4. A state witness is read with its frontier; the claim "applied or not" rests on the witness, not on the fault event.
5. Release or disarm, reset, and cancellation leave nothing armed, and repeated runs leave no leaked sessions, ports, listeners or processes.
6. The failure paths fail closed with the right kind: unsupported capability, observation loss, cancellation, host death. An unrecognised outcome is never a pass.
7. A retried open or arm with the same idempotency key returns the established result and never executes twice; a different request with the same key is refused.
8. Two concurrent consumers are isolated.

Items 3 to 5 are the remote projection of the fault lifecycle. A defect found here is fixed in the owning WU, never worked around in the client.

**G4 accepted (reviewer decision of 2026-11-20).** The `remote-integration-acceptance` job ran green on `linux-amd64` on `main` at 4ddcc75 (PRs #174 and #175). The reviewer decided that the Python suite is **not** required for G4: it stays a separate interoperability deliverable (AC-DU, ADR-0017 section 1), not built. The Go admission-barrier refinement of C71 is done. This accepts the automated integration acceptance gate only: it does not change the decision status of the Proposed remote surfaces it exercises (faults, holds, witnesses; topology and remote scenario execution are not built), which stay Proposed until their sketches are reviewed, and it claims no coherent whole remote API.

**Status after B5 (PR #170, Proposed).** Covered by the shared catalogue and run through the Go suite against a real host, the real sidecar and franz-go: item 1 (a host in child mode and a cluster reached by an unmodified client; explicit endpoints are exercised by the sidecar's own suites, not by a row here), item 2 (C08), item 3 (C37, C42, C43: a wait that returns when the fault fired before the wait was issued, and for the loss of an acknowledgment), item 4 (C42, C43: the high watermark of a partition offsets witness says applied or not, with a frontier, and the finished trace shows the rule's life), item 5 for disarm, disarm-all, cancellation and cleanup (C40, C41, C49, C53; leaked sessions and processes are checked only by the host exiting cleanly after every test), item 6 for unsupported capability, cancellation and an unrecognised result (C44, C49, C14, C17, C54; **not** host death), item 7 (C36, C52). **Added afterwards (#54, ADR-0017 "Decisions for review (G4 items 6 and 8)", Proposed): item 6 for host death (C71, C72) and item 8 (C73).** C71 kills the host child process hard with a session open, a rule armed, an established stream, a bounded wait, arms in flight and a finish in flight: every pending call fails closed, within its bound, with the transport's `UNAVAILABLE` and no typed result (never a success, a disarm or a complete trace), a mutation in flight is of unknown effect, and the sidecar and the listeners of the dead host are gone (the sidecar ends with its owner). C72 starts another host after the death: its instance id differs, a request naming the dead one is `host-restarted`, the dead session and every key of the dead host are `not-found`, and a creation key retried without naming the instance is a new request in a new world. C73 runs two independent clients concurrently against one host with the same rule ids and the same idempotency keys, one holding a request and one answered with an error, and shows that rules, holds, hit counts, events, witnesses and finish results never cross, with a bites-test that catches in-process doubles which share one kind of state across sessions. They run in the Java suite (the host process cannot be killed in-process, so it resets the transport of a relay), in the Go suite and in `acceptPinnedRemote`. The Go form of C71 now has an admission barrier (a relay withholds the host's answers, and the host's own idempotency records show both in-flight mutations were admitted before the kill). The CI job `remote-integration-acceptance` exists (`build.yml`, ubuntu, `linux-amd64`): it builds the pin and runs only `:kestrel-dist:acceptPinnedRemote`, so the Go suite is a visible check on the pinned artifacts (it also still runs inside `verifyDistribution` in the `dist` job, which is left as it is: that run is cheap beside the rest of `dist`, and trimming it would weaken `verifyDistribution` as the local release dry run). **Not covered: the Python suite (decided below: not required for G4), and a Linux run of the process-level assertions of C71 is the one the new job gives.** G4 was subsequently **accepted** by the reviewer on 2026-11-20 (see above). B1 (walking skeleton, PR #166), B4 and B4b (state witnesses, PRs #167 and #168), B5 (faults, PR #170) and C2b (holds, PR #173) are implemented and merged, the G4 rows C71 to C73 in PRs #174, #175 and #180; what remains of the remote side is topology and mutations, remote scenario execution (#144), remote oracles, the log read, the Python suite and shared mode (B6).

## 7. Closure matrix (all 40 issues)

"Closes in" is provisional until the amendments of section 8 are posted. The state column was reconciled with `main` on 2026-11-20 (PRs #164 to #182 merged); no issue was closed by that reconciliation.

| Issue | Closes in | State on `main` and rule | Transfer or decision |
|---|---|---|---|
| #7 | D10a (partial) | No second client passes the ADR-0013 contracts. Cannot close as written | Upstream proposal to #121's outcome |
| #13 | B3 | Javadoc item done; the runner now refuses as `Invalid` a rule armed after a `WaitFor` for a request it can select (PR #157, merged); whether the issue's remaining boxes are met is for the maintainer to tick | Hold expression to #58 and #125; #58 must not stay blocked by #13 |
| #26 | E2 | Nothing built (ADR-0009 harness planned) | Scope decision (section 5) |
| #31 | E1 | Done on `main` (verified by the checks of `verifyDistribution`, now including the package classification of #114); closure note prepared in the E1 PR | Follow-ups: SBOM, attestation, API compatibility check, release rehearsal, signing-key rotation |
| #32 | E2 | Mostly done by `kestrel-consumer-acceptance`; open: platform matrix, out-of-process path | Out-of-process path to #54; platform matrix as an explicit unsupported-platform criterion |
| #33 | D8 | `VariantSelection` records only the selected variant's verdicts | Result shape from A2; ADR-0007 update in the same PR |
| #53 | E2 (inventory only) | Epic stays open until ORKA stage 3 | Only inventory and matrix items tick at E2 |
| #54 | E2 | Stage 1 ticks at C4 (G5 accepted for the shadow integration). The remote foundation exists: `kestrel-host`, sessions, finish, await, witnesses, faults and holds (PRs #166, #168, #170, #173; witnesses, faults and holds Proposed) and the G4 rows (PRs #174, #175, #180; G4 accepted). Not built: topology, remote scenario execution, shared mode, the Python suite | #144 owns the first criterion; adjusts after G2 |
| #55 | C3 | Endpoints, topics, add/remove broker, recovery, loopback regression and the topology contracts done | Docker witness and generic contracts merged (PR #154), with the `docker-witness` CI job (PR #176); expansion to #90, lifecycle to #91 |
| #56 | C1 | OffsetCommit entities, the group predicate and typed before-apply errors merged (PR #171); coordinator keys, other APIs and partial failure not done | `UNKNOWN_PRODUCER_ID` to #63 before closing |
| #57 | D1 | `ApplyMutation` is refused at arm time | Needs C2, B4 and the per-capability route from A3 |
| #58 | C2 | Request and response holds for Produce and OffsetCommit merged (PR #172) and remotely, Proposed (PR #173); release after a bound and other APIs not done | Before-apply hold to #125 |
| #59 | D5a | No implementation | Placed before D3 and D4 |
| #60 | D2 | No implementation | Connection-scoped part waits for B2 |
| #62 | B4 | State witnesses merged (PR #167) and remotely, Proposed (PR #168); kfake refuses the log witness | W20 additions listed in B4; ADR-0012 and ADR-0010 changes first |
| #63 | D3 | No transaction capability | Receives #56's criterion; its transaction-version criterion transfers to #66 |
| #64 | D4 | No implementation | Coordinator move may be `Unsupported` |
| #65 | D5b | No implementation | Partition expansion to #90 |
| #66 | D6 | Compatibility gate and `MaxVersions` exist | Per-node ceilings and handshake faults open |
| #67 | D6 | Nothing exists | Decision (section 5) |
| #68 | B3 | The fault lifecycle is merged (PR #157) and remotely, Proposed (PR #170) | Retitle or split; outcome mapping decision |
| #69 | D7 | The first oracle slice is merged (PR #167); the full catalogue is not | First slice in B4; non-JVM evidence format to #144 |
| #90 | D10b | Blocked by #121 | May close as a recorded won't-do |
| #91 | D10b | Blocked by #121 | May close as a recorded won't-do |
| #93 | D8 | No composition ADR | A real-scenario criterion needs a catalogue that does not exist |
| #113 | E1 | Five of six criteria done (`central-published.sh`, `release-finalize.yml`, tests); closure note prepared in the E1 PR (merged, PR #177) | Rehearsal to the first-release checklist |
| #114 | E1 | Done and merged (PR #177): `kestrel-dist/package-classification.txt` is the one list; `verifyDistribution` fails on an unclassified package | None |
| #118 | A4 | Findings merged (PR #123); acceptance boxes unticked | Refresh text; ORKA-repository branch unverifiable here; loopback evidence to confirm |
| #119 | A1 | ADR-0015 merged as Proposed (PR #124); Accepted after the A1 review (2026-11-19, PR #153) | Done; follow-up issues per G1 |
| #120 | B2 | Connection identity merged (PR #155); the kfake request-lifecycle id is not provided | Request-lifecycle id part to #121 and #7 |
| #121 | A3 | ADR-0018 exists as Proposed (PR #149); routing policy decided at G3 | Add hold rows |
| #122 | A4 | Pinned consumption by version and checksum merged (PR #151); permanent storage not built | ADR-0008 update; pin procedure in `docs/` |
| #125 | C2 | Holds merged (PRs #172, #173; ADR-0015 accepted) | Add dependencies #56 and #62 |
| #130 | A2 | Investigation done (ADR-0017 sections 6 and 7); foundation accepted at G2 (2026-11-19, PR #163); witness, fault and hold surfaces implemented and Proposed; scenario and topology surfaces open | AC-01 to AC-26 as Java contract tests belong to #54 |
| #131 | A2 | Transport, hosting and authorisation settled in principle | Remote scenario model transferred to #144 |
| #132 | A2 | Register entirely unverified | Verification run before G2 |
| #133 | A2 (amendments accepted at G-B4 with PR #167) | Implemented by B4 | #144 owns remote workload coordination |
| #134 | A2 (design); B0 (implementation) | Implemented and merged (PR #164, tracked in #160) | Implementation needs its own issue |
| #143 | C2 | Spans B1, B4 and C2, all merged (PRs #166 to #173; the remote surfaces beyond B1 Proposed) | Must not break `ClusterMutationPort.execute` before A2 records the strategy |
| #144 | D9 | No ADR | ADR only; no catalogue exists to reference |

Coverage check: the 40 issues above are #7, #13, #26, #31, #32, #33, #53, #54, #55, #56, #57, #58, #59, #60, #62, #63, #64, #65, #66, #67, #68, #69, #90, #91, #93, #113, #114, #118, #119, #120, #121, #122, #125, #130, #131, #132, #133, #134, #143 and #144.

## 8. Amendments to post to the issues (pending review)

Nothing has been posted. After review, each amendment goes onto the affected issue as a comment, and only then does any closure rule above apply: #13, #56, #58, #59, #63, #65, #118, #120, #121, #125, #133, #134, #143 and the stale-text corrections for #118, #119, #122 and #125.
