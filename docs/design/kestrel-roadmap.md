# KESTREL roadmap: strategy, gates and the release profile

**Status:** strategic plan, not a decision record; nothing here changes an accepted ADR. [ADR-0015](../adr/0015-fault-model.md) was accepted at G1 (#119). [ADR-0016](../adr/0016-resource-model.md) and [ADR-0017](../adr/0017-remote-control-api.md) were accepted as the foundation at the G2 review of 2026-11-19; ADR-0017 accepted the whole Experimental pre-1.0 remote surface on 2026-11-23 and its extensions (rows C139 to C217) on 2026-11-27. Owner decisions of 2026-11-27 (#280) are recorded in "Gate status" and section 3: G2 (the remote surface and the MRCP with first-alpha scope) and G3 (ADR-0018 as the general kfake strategy) are decided; G4 is accepted; G5 is accepted for the shadow scope only; **G6 remains outstanding and first-alpha readiness is NOT READY.** Accepting the MRCP is not evidence that it is satisfied. Sections written before those decisions are historical where they say otherwise, and carry a "superseded" note where a later decision contradicts them.

This document keeps the strategic material only: the review gates and their decisions, the minimum releasable capability profile and the G4 acceptance suite. Planned and in-progress work is tracked as GitHub issues; the per-work-unit plan, the closure matrix of the original 40 issues and the amendments to post to them were removed once the issues carried them (Git history has them).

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

**First-alpha readiness: NOT READY.** G6 is outstanding. The required items of section 3 and the required clauses of section 7 are a work list, not a result.

**Gate status (2026-11-20; updated 2026-11-27, #280).** **G1: accepted** (ADR-0015, #119). **G2: design decisions resolved** (the API design and the MRCP; "G2" in section 5 and section 3). **G3: design decisions resolved** (ADR-0018 accepted as the general strategy; "G3" in section 5). **G4: accepted.** **G5: accepted for the optional ORKA shadow integration only** (section 4, C4; no parity or conformance claim; the scope limits are listed there). **G6: outstanding.** Accepting a gate accepts that gate only and is not evidence that the implementation satisfies it. *Superseded: the 2026-11-20 sentence that the Proposed API surfaces stay Proposed. ADR-0017 accepted the Experimental pre-1.0 surface on 2026-11-23 and its extensions C139 to C217 on 2026-11-27; the notes in section 6 and under C4 are dated records.*

## 3. Minimum releasable capability profile (MRCP; accepted 2026-11-27 with first-alpha scope, #280)

**Decision (owner, 2026-11-27, G2).** The profile M1 to M10 below is accepted as the scope of the first alpha. Accepting it is a scope decision. **It is not evidence that any item is satisfied, and first-alpha readiness is NOT READY** (G6 outstanding). Each item is met only by the automated acceptance in its row, run on the verified platform.

- **Required for the first alpha:** M1 to M10 as described. M5 is the committed-offset and log witnesses. M6 is verified cells or a documented `Unsupported`. M7 is a non-JVM consumer on **Go generated bindings** (no Python). M9 is pinned, checksummed consumption.
- **Verified platform:** `linux-amd64`. Other platforms are experimental and claim nothing.
- **Deferred (not in the first alpha):** a Python interoperability suite (AC-DU2); shared hosting; attachments, delegation and revocation; owner leases and durable recovery; non-loopback hosting (it needs an accepted authenticated and encrypted transport first); run expiry (a run is never evicted, the run cap is bounded); an independently published Go bindings module; a scenario file format and CLI; the complete scenario catalog; ORKA migration; a second backend; controller election, broker restart and storage recovery; comprehensive real-Kafka fault conformance (#26 stays open and its waivable gate unchanged).
- **A binary compatibility gate is required from 1.0** (#132, japicmp); it is not a first-alpha requirement.

**M5 evidence status.** A bounded kfake log witness now has a candidate implementation and activates the shared log contract tests. M5 remains unqualified until the native contract and integration tests pass; neither the requirement nor the real-Kafka capability is changed.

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

**Status of the profile and of M8.** The MRCP was proposed at the G2 review of 2026-11-19 (which accepted a foundation, not the profile) and is **accepted as the first-alpha scope** on 2026-11-27 (above); that is not evidence it is met. M8's "controller election and restarts stay `Unsupported`" holds: the deterministic selection of the lowest surviving broker when the controller is removed (ADR-0015) is not an election, and simulated availability is not a restart. M8's Docker reachability is checked by a dedicated CI job, `docker-witness` (`build.yml`, ubuntu), which runs `:kestrel-tests:kfake-backend:dockerWitness` (`DockerReachabilityWitness`). It stays out of `build` on purpose: it needs a Docker daemon and fails, never skips, without one. M8 is therefore CI-checked on `linux-amd64` only, and not a required check until the job has proved stable.

**Not in the profile** (post-release; see the deferred list above): D1 to D10b, B6 (shared host) unless the first release requires it. The "required hardening" D10a is in the profile only for lifting the *experimental* label of M3's acknowledgment loss; without it M3 ships with that label.

## 4. Work units

Tracked as GitHub issues (the original Milestones A to E: foundations, execution foundations, ORKA capability, general capabilities D1 to D10b, hardening and release). The evidence of the one gate-bearing unit follows.

**C4, ORKA acceptance (G5).** The spike's idempotent-retry test through the pinned artifacts and the remote surface, in shadow mode, with a negative control and a focused real-Kafka comparison. Done in the ORKA repository `goodlabs-studio/orka-lite-protocol-tests` (PRs #34, #35 and #38 merged into its `kestrel-integration` branch), pinned to KESTREL `main` at f2d72dd (archive `0.1.0-pin.c4b`, sha256 `6beceda9d314ee308b89b7aba76339614d634df7fa01540827547e897f234b34`): the idempotent-retry shadow test with 3 KESTREL and 2 real-Kafka negative controls, and a real-Kafka 3.7.0 comparison. **Scope limits:** the Docker runs were agent-reported on Windows only; the proxy image is local and unpushed, with no registry digest; the pin archive is not permanently hosted (#122); no parity or conformance with Kafka is claimed (#26 stays open); ORKA's own `main` does not yet take the branch. G5 accepts the optional shadow integration with no ORKA concept in a KESTREL production module; it does not accept the Proposed remote surfaces it uses

## 5. Gate decisions and open decisions

G1 (ADR-0015) was accepted with amendments that are now part of ADR-0015; the decisions of the 2026-11-19 review follow.

### G2: the API design

**Resolved (2026-11-27, #280).** The G2 design decisions are resolved: the whole currently specified remote surface was accepted by ADR-0017 on 2026-11-23 as **Experimental and pre-1.0**, its extensions (rows C139 to C217) were accepted on 2026-11-27 as extensions of that Experimental `kestrel.remote.v1` (no stable-release guarantee), and the MRCP is accepted with first-alpha scope (section 3). The text below is the record of the review of 2026-11-19 and is historical where it says the surface was not accepted, or that the MRCP stayed proposed (item 9).

**Decided at the G2 review of 2026-11-19, narrowly (historical).** The foundation was accepted, the whole surface was not. Per [API_DESIGN.md](../policy/API_DESIGN.md) (review the whole surface, then slice) nothing accepted calls the result a coherent Java and remote API.

Accepted as the foundation:

1. **ADR-0016 sections 1 to 8** and **ADR-0017 sections 1 to 7**: Java owns execution semantics and the remote API maps to the same engine; a new versioned gRPC consumer API separate from the backend control protocol; the Java `kestrel-host`, child mode by default (shared mode supported but built later, B6); attachment-based authorisation with bearer credentials, the child-mode bootstrap through a provisioned principal; retries by client idempotency key, a retained operation record and `Operation.Get`, with refusal instead of unsafe replay (with the documented v1 limits ADR-0017 states: the lifetime session-creation cap, and shared-mode provisioning and TLS deferred); shared semantic acceptance contracts exercised through Java, Go and Python bindings.
2. **The tiered unknown-item rule** replaces ADR-0017's "an unknown received event is ignorable": informational events are ignored but counted and preserved (a "never" claim over a trace with unrecognised events is undecided); subscription-ending signals, terminal states, outcome kinds and error kinds fail closed; an unsupported requested action is refused before any change; the client states required features and the host refuses unknown ones.
3. **The B1 schema sketch** must include the session credential verifier (fixed in the B1 message sketch, now superseded by `remote.proto`); the sketch itself is not accepted as a schema.
4. **`BackendError.Unresolved`** for effect-unknown mutations; the Java handle refuses conflicting mutations after it until reconciled or session end; an admitted run's `InvalidArgument` defaults to `InfrastructureError` unless KESTREL can establish that the scenario itself is invalid.
5. **ADR-0014's amendment** (one canonical await with a sealed result, a finisher that subscribes from sequence 1 before closing so close-before-drain is kept, thread-safety and callback-executor rules, `Closed` semantics, the refinement of "adds no semantics") is promoted into the ADR.
6. **ADR-0010** gains the additive error kinds of [java-remote-mapping.md](java-remote-mapping.md); the protocol stays v1.
7. The **data-plane connection id** row and the **hold-state** and **evidence-taxonomy** reconciliations are decisions in ADR-0016, as they now match accepted ADR-0015 section 3a, ADR-0015 section 6 and the connection identity of ADR-0006 (#120).
8. **Pre-1.0 compatibility policy (#132):** keep `ClusterMutationPort.execute` and add a separately named result-returning operation; default methods throwing `CapabilityMissing`; successor types; added record components are listed pre-1.0 breaks.
9. **The MRCP stays proposed** (the Docker witness of M8 has a dedicated CI job, `docker-witness`, which is not part of `build`; the profile was not accepted by G2). *Superseded 2026-11-27: the MRCP is accepted with first-alpha scope (section 3).*

Not accepted at that review (superseded by ADR-0017, 2026-11-23 and 2026-11-27, as above), and out of scope until a sketch is reviewed: everything remote about faults, holds, witnesses, topology and scenario execution; any schema; the semantic-equivalence table and its owner (mapping document, section 4); the `ScenarioResult` resolution shape below. G2 says nothing about #54's first acceptance criterion, which depends on #144.

Status of the five blocking gaps of the provisional A2 review: (1) ADR-0015 as a baseline: **closed**, ADR-0015 is accepted. (2) The outcome and failure mapping and the rule that an unrecognised item never reads as a pass: **closed for the foundation** (mapping document, sections 1, 2.1 and 3, as decided above). (3) The idempotency scope and retention of an **execution**: **open**, owned by remote scenario execution (#144); this plan assumes it is deferred there, which the review did not state. (4) Typed backend errors (#134) before the host: the kinds are decided; **the order of B0 against B1 is still open**. (5) The effect-unknown mapping: **closed** (`BackendError.Unresolved`).

Follow-up decisions (review of the G2 foundation PR, 2026-11-19): **(a)** the **lifetime session-creation cap** is accepted for v1, but its numeric value (10,000 in the design record) is **not normative**: the host advertises its configured limit and returns `resource-exhausted` instead of recycling identities. **(b)** Execution identity and idempotency scope is **partially deferred to #144**: session operations and creation are settled; scenario-execution identity, retention and idempotency stay open. **(c)** The **B1 schema sketch stays Proposed**; the initial `.proto` is approved as part of the B1 implementation PR, built from the accepted semantic model, with the consumer contracts demonstrated before merge. **(d)** **Semantic-equivalence ownership:** a shared consumer-contract test suite is the authoritative executable specification, with `docs/design/java-remote-mapping.md` as the maintained human-readable mapping; Java, Go and Python conformance tests reference the same scenario identifiers; the initial implementation belongs with B1. **(e)** **Message tiers:** every new enum, oneof member and message that affects compatibility has a documented tier; B1 adds schema review checks and negative compatibility tests (a Tier 1 unknown observation preserves trace uncertainty, a Tier 2 unknown terminal item fails closed, a Tier 3 unsupported request is rejected before any mutation). **(f)** B0 (typed backend errors) goes before the host; B1 then begins without another G2 gate.

Still open after G2: the outcome of the informational binary-compatibility check (japicmp) of #132, to be required when the corresponding binary-compatibility changes are implemented; the Java reconciliation mechanism after `Unresolved`.

### G3: kfake strategy

**Resolved (2026-11-27, #121, #280).** ADR-0018 is **accepted as the general strategy**. Route authorisations: the KESTREL-side wrapper over existing kfake APIs is approved; small upstream extensions are preferred, but submitting one is separately authorised; the existing eight vendored patches are approved; further patches need separate architectural authorisation; an independent fork is not authorised; another backend is a valid option but not authorised; the `Unsupported` boundary is approved. The eight-week upstream window, pinning, canaries and licensing stand, and the patch cap stays removed. Accepting the strategy is not evidence that every route is implemented (ADR-0018 states what is). The next paragraph is the historical state at 2026-11-19.

*Historical (2026-11-19).* The routing policy was decided on 2026-11-19 (below) and ADR-0018 was drafted as Proposed (PR #149). Open work: #121 was wholly open. The decisions it had to make, per limitation: after-apply acknowledgment (#7), connection identity and request-lifecycle callback (#120, only the kfake-side part), hold and response-retention mechanisms (#58, #125), request-triggered mutation atomicity (#57), partition expansion (#90), controller election and broker unavailability (#91). Add hold rows, which #121's table lacks.

### Decisions recorded (review of 2026-11-19)

| Gate or item | Decision |
|---|---|
| **G1** | Accept ADR-0015, including discard on connection loss, **after** the frame-lifecycle wording of section 3a is corrected: hold resolution and transport-frame retirement are distinguished (a released hold's frame stays until its response is handled or the connection ends; a discarded hold's bookkeeping is retired safely). The acceptance is a separate change after the amendments PR. `acks=0` behaviour is preserved until #56 implements the approved change and amends ADR-0011. |
| **G2** | **Foundation accepted, narrowly, at the review of 2026-11-19** (items 1 to 9 of "G2: the API design"); at that date the whole surface was not accepted and the remote faults, holds, witnesses, topology and scenario execution stayed Proposed. **Superseded:** ADR-0017 accepted the Experimental pre-1.0 remote surface (2026-11-23) and its extensions C139 to C217 (2026-11-27), and the MRCP was accepted with first-alpha scope on 2026-11-27 (section 3). The policies were imported and the review made against them. Earlier text here, "Not passed", is superseded. |
| **G3** | Approve the routing policy: capability-specific routes, keep the existing wrapper where proven, **no maintained fork now** (any fork is approved separately). Unverified holds stay unsupported. Both the non-blocking request-hold test and the connection-loss detection test are required before `HoldRequest` is advertised. An eight-week upstream-response window is set for any upstream proposal. *2026-11-27: ADR-0018 is accepted as the general strategy with the route authorisations in "G3" above.* |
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

A CI check on `linux-amd64` (originally the job `remote-integration-acceptance`, now the pinned-remote tasks that `verifyDistribution` runs in the `dist` job), using only the pinned artifacts, with no KESTREL source tree and no Go toolchain for the sidecar in the consumer step. It fails the build, and G4 is passed when it is green. Each item is an automated assertion:

1. A Go test starts `kestrel-host` (child mode), opens a cluster with explicit endpoints and reaches it with an unmodified Kafka client.
2. The client's produce is observed through the remote stream with typed, never-defaulted fields; a live prefix is distinguishable from a completed trace.
3. A fault is armed before the traffic, the client observes the effect, and a bounded wait returns when the fault has fired, including when it fired before the wait was issued.
4. A state witness is read with its frontier; the claim "applied or not" rests on the witness, not on the fault event.
5. Release or disarm, reset, and cancellation leave nothing armed, and repeated runs leave no leaked sessions, ports, listeners or processes.
6. The failure paths fail closed with the right kind: unsupported capability, observation loss, cancellation, host death. An unrecognised outcome is never a pass.
7. A retried open or arm with the same idempotency key returns the established result and never executes twice; a different request with the same key is refused.
8. Two concurrent consumers are isolated.

Items 3 to 5 are the remote projection of the fault lifecycle. A defect found here is fixed in the owning WU, never worked around in the client.

**G4 accepted (reviewer decision of 2026-11-20).** The `remote-integration-acceptance` job ran green on `linux-amd64` on `main` at 4ddcc75 (PRs #174 and #175). The reviewer decided that the Python suite is **not** required for G4: it stays a separate interoperability deliverable (AC-DU, ADR-0017 section 1), not built. The Go admission-barrier refinement of C71 is done. This accepts the automated integration acceptance gate only: it did not change the decision status of the remote surfaces it exercises, and it claims no coherent whole remote API. *Superseded for status: those surfaces are accepted as Experimental and pre-1.0 by ADR-0017 (2026-11-23, extensions 2026-11-27); the Experimental label stands.*

**Status after B5 (PR #170; historical, written while the surface was Proposed; it is now accepted as Experimental and pre-1.0 by ADR-0017, and the "Proposed" labels in this paragraph are superseded).** Covered by the shared catalogue and run through the Go suite against a real host, the real sidecar and franz-go: item 1 (a host in child mode and a cluster reached by an unmodified client; explicit endpoints are exercised by the sidecar's own suites, not by a row here), item 2 (C08), item 3 (C37, C42, C43: a wait that returns when the fault fired before the wait was issued, and for the loss of an acknowledgment), item 4 (C42, C43: the high watermark of a partition offsets witness says applied or not, with a frontier, and the finished trace shows the rule's life), item 5 for disarm, disarm-all, cancellation and cleanup (C40, C41, C49, C53; leaked sessions and processes are checked only by the host exiting cleanly after every test), item 6 for unsupported capability, cancellation and an unrecognised result (C44, C49, C14, C17, C54; **not** host death), item 7 (C36, C52). **Added afterwards (#54, ADR-0017 "Decisions for review (G4 items 6 and 8)", Proposed): item 6 for host death (C71, C72) and item 8 (C73).** C71 kills the host child process hard with a session open, a rule armed, an established stream, a bounded wait, arms in flight and a finish in flight: every pending call fails closed, within its bound, with the transport's `UNAVAILABLE` and no typed result (never a success, a disarm or a complete trace), a mutation in flight is of unknown effect, and the sidecar and the listeners of the dead host are gone (the sidecar ends with its owner). C72 starts another host after the death: its instance id differs, a request naming the dead one is `host-restarted`, the dead session and every key of the dead host are `not-found`, and a creation key retried without naming the instance is a new request in a new world. C73 runs two independent clients concurrently against one host with the same rule ids and the same idempotency keys, one holding a request and one answered with an error, and shows that rules, holds, hit counts, events, witnesses and finish results never cross, with a bites-test that catches in-process doubles which share one kind of state across sessions. They run in the Java suite (the host process cannot be killed in-process, so it resets the transport of a relay), in the Go suite and in `acceptPinnedRemote`. The Go form of C71 now has an admission barrier (a relay withholds the host's answers, and the host's own idempotency records show both in-flight mutations were admitted before the kill). The CI job `remote-integration-acceptance` exists (`build.yml`, ubuntu, `linux-amd64`): it builds the pin and runs only `:kestrel-dist:acceptPinnedRemote`, so the Go suite is a visible check on the pinned artifacts (it also still runs inside `verifyDistribution` in the `dist` job, which is left as it is: that run is cheap beside the rest of `dist`, and trimming it would weaken `verifyDistribution` as the local release dry run). **Not covered: the Python suite (decided below: not required for G4), and a Linux run of the process-level assertions of C71 is the one the new job gives.** G4 was subsequently **accepted** by the reviewer on 2026-11-20 (see above). B1 (walking skeleton, PR #166), B4 and B4b (state witnesses, PRs #167 and #168), B5 (faults, PR #170) and C2b (holds, PR #173) are implemented and merged, the G4 rows C71 to C73 in PRs #174, #175 and #180; what remains of the remote side is topology and mutations, remote scenario execution (#144), remote oracles, the log read, the Python suite and shared mode (B6).

## 7. First-alpha scope of the acceptance contracts (AC-01 to AC-26, AC-DU1 to AC-DU3)

Owner decision of 2026-11-27 (#280): every clause of the acceptance contracts in [remote-control-foundation.md](remote-control-foundation.md) section 8 is classified as **required for the first alpha**, **deferred** (planned, not in the first alpha) or **outside alpha scope** (depends on something that does not exist and is not planned for it). The **status** column is copied from the verification map of section 8.2 of that document (derived from the tests, 2026-11-27) and is independent of the classification: a required clause may be Verified, Partial or Not built, and classifying a clause as required is not evidence that it is met. Status counts: 6 Verified (AC-03, 04, 07, 16, 21, 22), 18 Partial, 2 Not built (AC-12, AC-14). The direct-usability contracts are outside that map. First-alpha readiness remains **NOT READY**.

| AC | Status (8.2) | Required for alpha | Deferred or outside alpha scope | Required, not yet covered (alpha work list) |
|---|---|---|---|---|
| AC-01 | Partial | The retry rule; (a) two concurrent copies of one key; (b) a cancelled RPC or expired deadline mid-execution, then a repeat | none | The lost-acknowledgment add-broker example; (a) for a cluster mutation; (b) has no test |
| AC-02 | Partial | Key reuse by a different request, including close and finish and an ordinary mutation against a close's key | Operation `cancel`: **outside** (the host has no operation-cancel command) | A close against an ordinary mutation's key, and the reverse (cancel is outside alpha scope and not on this list) |
| AC-03 | Verified | All | none | none |
| AC-04 | Verified (historical classification, kept) | All | none | **Required, unasserted:** concurrent `busy` on the cluster-mutation boundary (C144 asserts only the unresolved case). Decision: this is an outstanding alpha requirement, because cluster mutations are alpha-required and AC-04 is required; it needs a test and changes no classification of 8.2 |
| AC-05 | Partial | Unresolved operation, locked resource, `unresolved-conflict`, never a success | "After resolution by inspection the resource is free": **deferred** (the boundary is held until the session ends; no resolve command) | none beyond the deferred clause |
| AC-06 | Partial | All | none | A command needing several resources takes all its locks or none |
| AC-07 | Verified | All | none | none |
| AC-08 | Partial | All | none | No cross-cutting test over every kind of refusal |
| AC-09 | Partial | The recovery authority reads the close result through `Operation.Get` | The close revoking the owner credential: **deferred** (attachments, revocation); `history-unavailable` after expiry: **deferred** (run expiry, durable recovery) | none beyond the deferred clauses |
| AC-10 | Partial | All | none | Create, lose the response, retry, then use the client's own secret |
| AC-11 | Partial | `host-restarted` refusal; no resource of the previous instance reported live | Distinguishing KESTREL-owned effects ended from effects outside its ownership unknown: **deferred** (durable recovery) | The refusal is not asserted from a restarted Java host (the Go suite covers C72) |
| AC-12 | Not built | none | **Deferred**: revocation at a host position, `revoked` refusal and event (attachments, delegation, revocation) | none |
| AC-13 | Partial | Identical refusal for unknown sessions with no state change and no existence signal | The "forbidden" half: **deferred** (no permission model) | Exhaustive coverage over the Faults, Cluster, Scenarios and State services (currently sampled) |
| AC-14 | Not built | none | **Deferred**: owner lease, resume, `expired` (owner leases, durable recovery) | none |
| AC-15 | Partial | All | none | A hard kill of the host's owner measured against the configured grace |
| AC-16 | Verified | All | none | none |
| AC-17 | Partial | All | none | A dropped-and-resumed session stream delivering each event once, and a lost range reported explicitly, on the host's stream |
| AC-18 | Partial | All | none | A slow subscriber ending `observation-lost`, bounded host memory, mutations not delayed |
| AC-19 | Partial | A hold release racing loss of the connection and the close of the session | The race against an operation `cancel`: **outside** (no such command) | A concurrent release-versus-loss or close race (the tests establish order sequentially) |
| AC-20 | Partial | Verifier-only credentials; a non-loopback listener is refused (holds by construction) | TLS on the host's own listener: **deferred** (non-loopback hosting needs an accepted authenticated and encrypted transport first) | A test of the non-loopback refusal; a presented verifier digest is not a credential |
| AC-21 | Verified | All | none | none |
| AC-22 | Verified | All | none | none |
| AC-23 | Partial | Session creation by the launcher's single provisioned principal, idempotent per key | Provisioning further principals: **deferred** (shared hosting); attachment secrets: **deferred** | none beyond the deferred clauses |
| AC-24 | Partial | All | none | The refusal's lifetime hint; a creation key re-answered after its session closed |
| AC-25 | Partial | All | none | One logical request serialised differently by two bindings, sent to one host; can be satisfied using the existing Java and Go bindings; the deferred Python suite (AC-DU2) is not required |
| AC-26 | Partial | Reads by the principal for a creation key, and by the retained recovery authority | Reads by an attachment with the right permission: **deferred** (attachments, permissions) | none beyond the deferred clause |
| AC-DU1 | outside the 8.2 map | Go, plain generated bindings (M7) | none | Not mapped to rows by 8.2 |
| AC-DU2 | outside the 8.2 map | none | **Deferred**: the Python interoperability suite | none |
| AC-DU3 | outside the 8.2 map | Go, plain bindings: the next step of an `unresolved` outcome is documented | none | Not mapped to rows by 8.2 |

Beyond these clauses the first alpha also needs the evidence for M1 to M10 (section 3), including the log witness of M5, which requires native qualification of the bounded log implementation.