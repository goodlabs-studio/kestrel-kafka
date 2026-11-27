# ADR-0018: The kfake extension strategy

**Status:** Proposed (#121) as a general strategy. Nothing in the routing policy below is accepted as a whole. It decides **per capability** how each thing kfake cannot do today is reached: upstream contribution, maintained fork, KESTREL-side wrapper, another backend, or a declared capability boundary. It builds on ADR-0011 (the backend), ADR-0013 (the transport wrapper) and ADR-0015 (the fault model, section 10 and open questions 1, 7 and 8), and it is bounded by ADR-0003 (portability), ADR-0004 (no silent pass) and ADR-0009 (conformance).

**What is accepted, individually.** Eight patches to kfake exist (`kestrel-backends/kfake/third_party/kfake/PATCHES.md`), each authorised by the owner decision recorded in the amendment named below, within the "Fork discipline" section. Their acceptance does not accept this strategy, a fork in general, any upstream proposal or a second backend, and the next patch needs its own authorisation.

| Patch | What kfake gains | Authorised by |
|---|---|---|
| 1 | A connection its owner vouches for (`KestrelTrusted`): SASL complete, every ACL passes, no user | Amendment of 2026-11-24 (second) |
| 2 | `Cluster.SetController`: a controller chosen natively | Amendment of 2026-11-24 (second) |
| 3 | `Cluster.CurrentRequest`: the connection, position and ids of the request a control handles | Third amendment (2026-11-25) |
| 4 | `Cluster.SetCoordinator`: one key's coordinator moved natively | The removal of the cap (third amendment, 2026-11-25), as recorded in route 6; no separate acceptance record |
| 5 | A parked Fetch given to the controls that ask for it again | Amendment of 2026-11-26 (patch 5) |
| 6 | A connection opened for a principal that already authenticated | Amendment of 2026-11-26 (patch 6) |
| 7 | The protocol kfake holds for a group (`GroupInfo.Type`) | Amendment of 2026-11-26 (patch 7) |
| 8 | An administrative call reports whether it ran (`ErrStopped`) | Amendment of 2026-11-26 (patch 8) |

**Review:** the G3 review (2026-11-19) approves the **routing policy**: capability-specific routes, the existing wrapper where proven, **no maintained fork now** (a fork is approved separately), and unverified holds stay unsupported. It does not approve unverified implementation claims. Moving the decision status to Accepted is a separate step.

**Implementation:** Partial. The wrapper routes 5, 5b and 8 (request hold, response hold) are implemented by C2 (#125, #58) behind both required tests (see "Implementation notes"), and the eight patches above are implemented and regression-tested. The sidecar therefore builds against a patched copy of kfake, so "no fork" holds only for the routes that name no patch. No upstream issue or proposal has been made, no fork repository exists and no second backend exists: nothing here left the repository. The per-capability routes that name an upstream proposal, a fork repository or another backend, and the boundaries, are otherwise unimplemented.

## Context

Several needed behaviours cannot be done with kfake today, and each issue waited on "upstream kfake" without a shared decision about how. The ORKA extraction guidance is that where kfake cannot provide faithful behaviour, KESTREL extends it through a maintained integration or implements another backend behind the existing ports. Until now there was no decision between those routes, no criteria and no owner (#121). #7 covered only the after-apply upstream proposal.

kfake is `github.com/twmb/franz-go/pkg/kfake`, pinned in `kestrel-backends/kfake/go.mod` as a pseudo-version (`v0.0.0-20261109062748-d6ea02a174bc`, franz-go v1.22.3, kmsg v1.15.1) and resolved through a `replace` to the patched copy in `third_party/kfake` (see the patches above). It is pre-1.0 and has no release tags (`docs/spikes/kfake-feasibility.md`, "What was tested"). Its licence is BSD-3-Clause (the franz-go `LICENSE`, "Copyright 2020, Travis Bischel"), so a vendored or forked copy is permitted with attribution and the licence text kept.

## Decision

### Criteria

Each route is judged on: fidelity to real Kafka (a Kafka-visible approximation is labelled as one, never sold as the real thing: ADR-0015, #65); maintenance cost; upstream receptiveness (unknown: nobody has asked, and this ADR does not ask); licence and attribution; version pinning and the canary; the effect on the Go build and the distributed sidecar (ADR-0008, ADR-0011: a fork changes what `go.mod` resolves and what the release reproduces); and the standing rule that **domain contracts are never bent to fit a kfake limitation** (AGENTS.md). Where kfake cannot honour a capability, the backend does not advertise it and a scenario needing it is `Unsupported` with the missing ids named (ADR-0004).

### Decision order

Per capability, never once for all of kfake:

1. **Upstream first**, when the change is small, general (useful to any kfake user) and has a precedent in kfake's own public API.
2. **A maintained fork or patch set** only when upstream is declined or has no answer within a stated time (below) and a consumer needs the capability.
3. **Another backend** (a real Kafka/KRaft cluster, ADR-0009 and #26) when fidelity is the point, or the change is a semantic one kfake does not want.
4. A **wrapper** is not a rung of this ladder but the standing mechanism for what the public API plus the `ListenFn` hook can already carry. It is chosen when it needs no kfake change, and it always carries a canary.
5. A **capability boundary** (`Unsupported`, documented) when no route is justified. It is a valid outcome, not a failure.

A route that reaches outside the repository (an upstream issue or pull request, a fork, a second backend) is **outward-facing or large and needs separate approval** (section "What needs separate approval"). This ADR only drafts it.

### Summary

The route analysis below was written when each capability was first considered (#121); where it says a capability "stays refused" or is "unadvertised until a route exists", read it as the analysis of that route. What a backend advertises today is `capability.Advertised()` and the verified state is in ADR-0011, ADR-0013 and ADR-0015; this ADR decides routes, not support.

| # | Limitation | Recommended route | Owner |
|---|---|---|---|
| 1 | After-apply acknowledgment loss | Wrapper (stays experimental); upstream proposal drafted as hardening | #7 |
| 2 | Connection identity, request lifecycle | **Resolved by patch 3** (native request identity); the wrapper mints connection ids (#120) | #120, #121 |
| 3 | Expand partitions outside the request path | Upstream (one public call); boundary until then | #90 |
| 4a | Controller election on removal | Upstream; boundary until then (patch 2 chooses a controller; no election is simulated) | #91 |
| 4b | Unavailable broker, restart keeping data | **Unsupported boundary**; a bounded wrapper spike is the only next step | #91 |
| 5 | Hold or delay a response, same-connection ordering | Wrapper; the ordering is real Kafka behaviour, surfaced not fixed | #58 |
| 5b | Response retention and release (`BEFORE_SEND`) | Wrapper, only with its own contract; implemented by C2 (#58) behind `HoldContract` | #58, #68 |
| 6 | Move one group's coordinator in isolation | **Superseded by patch 4** (native per-key coordinator); formerly an Unsupported boundary | #57, #56 |
| 7 | Faithful ISR, replication, storage | **Unsupported boundary** on kfake; fidelity cases go to a real-Kafka backend via #26 | #65, #26 |
| 8 | `BEFORE_APPLY` request hold with connection-loss detection | Wrapper over documented kfake controls; advertise only if the contract proves it | #125 |
| 9 | Request-triggered mutation atomicity | Public API called inside a control; per-capability verification, no kfake change | #57 |

### 1. After-apply acknowledgment loss (#7)

**Current state.** kfake can answer a fixed allow-list of after-apply errors but cannot apply a request and lose its acknowledgment (`docs/spikes/kfake-feasibility.md`, 3a and 3b). The sidecar does it in the `ListenFn` wrapper: `tconn.Write` (`kestrel-backends/kfake/adapter/cluster/transport.go`, the `f.withhold != nil` branch) discards the response and closes the connection. It rests on three undocumented kfake properties (ADR-0013: one request in flight per connection, a response is one `Write` whose first 8 bytes are size and correlation id, a request is applied before its response is written). Evidence: `spike/after_apply_test.go` (`TestDisconnectAfterApplyThroughTransportWrapper`, line 106), the contract `AfterApplyFaultContract`, and `LostAcknowledgmentRecoveryTest`. The capability is advertised and experimental until a second Kafka client passes the same contracts.

**Options.** Upstream: a documented fault action for "after apply: drop or disconnect" next to `Fault.Err`. Fork: a few lines in kfake's response path. Wrapper: what exists. Other backend: not justified for this alone.

**Recommended.** Keep the **wrapper** as the supported route; it works, is contract-proven for one client family and fails closed. Draft the upstream proposal (a documented after-apply disconnect or drop) as **hardening that would turn three undocumented assumptions into contract**, not as a blocker. No fork: the wrapper already delivers the behaviour, so a fork would add maintenance for no new capability. Promotion from experimental needs the second client (#7), independent of this ADR.

**Boundary.** None for the acknowledgment loss. An after-apply error answer outside the advertised allow-list stays refused (`capability.Advertised()`, ADR-0013 "Not done").

### 2. Connection identity and request lifecycle (#120, #7 comment)

**Resolved (patch 3, third amendment of 2026-11-25).** kfake already knew which connection and which position a request had and discarded it at the processing boundary; patch 3 (`Cluster.CurrentRequest`) hands it to the control that handles the request, and the production transport attributes by that identity (ADR-0013). Byte-identical requests of separate connections are attributed correctly, the tolerated ambiguity of ApiVersions and Metadata is gone, and the session fails closed only for a request it cannot identify at all.

**Original analysis (before patch 3).** A control received the parsed request and no connection, so the wrapper attributed a frame to a request by fingerprint (API, version and body digest) and failed closed when two connections held identical oldest frames; only ApiVersions and Metadata were tolerated (#71, #94). The options were (a) mint an opaque connection id in the wrapper (done under #120: identity of a connection is not attribution of a request to it), (b) obtain the connection or a request id from kfake (upstream or a small patch; patch 3 is this), (c) keep the tolerance. The patch was the fallback for a consumer scenario that needs byte-identical concurrent requests attributed. No upstream proposal has been made.

### 3. Expand partitions outside the request path (#90)

**Current state.** kfake's `CreateTopic` and `DeleteTopic` are public and run outside the request path (`topic_lifecycle.go`, `Cluster.CreateTopic` and `Cluster.DeleteTopic`), which is how ADR-0011 offers them. Adding partitions exists only as the request handler `handleCreatePartitions(creq *clientReq)` (`37_create_partitions.go`, line 25), which needs a request. `cluster.mutation.expand-partitions` is modelled and contract-ready (`TopicsContract`) and not advertised (ADR-0011, "Topic administration"). Sending a real CreatePartitions from the sidecar is rejected by #90's requirements: it would pass through the engine and be recorded, counted and open to faults.

**Options.** Upstream: a `Cluster.CreatePartitions`-style public call beside `CreateTopic`; the precedent and the shape are the same. Fork: the same patch, kept locally. Wrapper: none without a synthetic request. Another backend: disproportionate.

**Recommended.** **Upstream**: the smallest and most natural proposal in this ADR (one public method, an existing precedent). Until it lands, the capability stays refused (today's behaviour). A fork is justified only if upstream declines and a consumer needs expansion.

**Boundary.** Unadvertised until a route exists.

### 4. Controller election and broker availability (#91)

**Current state.** kfake sets the controller once, to the last broker (`kfake` `cluster.go`, `c.controller = c.bs[len(c.bs)-1]`), and its only node operations are `AddNode` and `RemoveNode`. `RemoveNode` closes the listener only. The sidecar ends a removed broker's connections itself and refuses to remove the controller, the last broker or an unknown one (`adapter/cluster/cluster.go`, `RemoveBroker`, ADR-0011 "Broker lifecycle"). An unavailable broker and a restart that keeps state are not modelled, in the backend or the domain. ORKA's `availability_test.go` depends on them (#91).

**4a. Controller election on removal.** Upstream: when the controller node is removed, elect another (the lowest remaining id is enough). This is a semantic change to kfake, but small and one a Kafka user would expect. A wrapper would have to rewrite Metadata responses, which is response patching (#59) and a fidelity risk. **Recommended: upstream, then the sidecar's refusal is lifted.** Until then the refusal stays. Patch 2 (`SetController`) lets a scenario choose the controller natively; no election is simulated and the controller still cannot be removed.

**4b. Unavailable and restarted brokers keeping data.** kfake has no node state between present and gone. Options: upstream (a node up/down state is a large change to kfake's model and not obviously wanted); fork (we would own a new lifecycle state in someone else's simulator: the worst maintenance profile in this ADR); wrapper (the transport already owns listeners and connections, so refusing a node's connections while kfake keeps the node and its data is conceivable, with leaders moved away through the public `MoveTopicPartition`, but Metadata would still list the broker, a Kafka-visible deviation that is **unverified**); real Kafka (restart fidelity is exactly what a real cluster has). **Recommended: an Unsupported boundary.** The only next step is a **bounded wrapper spike under #91** that must state what a client sees compared with a stopped real broker; a fork is **not** recommended; a real-Kafka backend is the right home for fidelity here and waits for #26. ORKA's availability scenarios stay re-expressed only for what kfake supports (#55).

### 5. Hold or delay a response, and the same-connection ordering hazard (#58)

**Current state.** The spike held a request with `SleepControl` (`spike/lifecycle_test.go`, line 35) and showed that requests on one connection are answered in order, so a held request blocks later ones on that connection (`TestHoldingARequestBlocksLaterRequestsOnTheSameConnection`, line 183), while `SleepOutOfOrder` lets later requests run (line 192). Production already sets `kfake.SleepOutOfOrder()` (`adapter/cluster/cluster.go`, line 142). Response holds are not modelled or advertised (ADR-0015 section 10).

**Options.** The hazard is not a kfake bug: Kafka answers one connection's requests in order, so a withheld response blocks later responses on that connection in a real broker too. "Without the hazard" is therefore only needed to let a request overtake over **another** connection, which works.

**Recommended.** **Wrapper**, as ADR-0015 section 3 already states: a limit surfaced as a capability characteristic and a contract, never hidden or worked around by reordering. No upstream change and no fork.

**Boundary.** A scenario that needs a request to overtake a held one on the same connection is refused.

### 5b. Response retention and release at `BEFORE_SEND` (#58, #68)

**Current state.** `tconn.Write` receives the encoded response bytes and already decodes response errors (`transport.go`, line 355 onward), so access to the bytes is not what is missing. What is missing is a **contract-backed mechanism to retain, release, replace or patch** a response safely (ordering, lifetime, correlation, failure paths; ADR-0015 section 2). ADR-0015 open question 7 asks whether the wrapper is enough.

**Recommended.** **Wrapper** extension, in the same file as the after-apply drop, advertised **only** with its own contract (retention bounded, release on signal and on session close, no stranded socket, the retained bytes released unchanged). It inherits the same three undocumented assumptions as route 1, so it is experimental on the same terms and covered by the same canary. Whether a blocked `Write` stalls only its own connection or kfake's request loop is **not established here**; #58 proves it first, and if it stalls the loop the capability is refused rather than approximated. Typed patching (#59) is a separate decision: it needs re-encoding and is not recommended from this ADR.

**Boundary.** `BEFORE_SEND` was refused until the contract existed; it is advertised now that `HoldContract` proves it.

### 6. Move one group's coordinator in isolation (#57)

**Current state.** kfake's `RehashCoordinators` bumps one generation counter, so **every** group and transactional id is rekeyed (`kfake` `cluster.go`, `c.coordinatorGen.Add(1)`; its comment says "All group and transacational ID coordinators"). ORKA's scenarios run serially for this reason (#57).

**Options.** Upstream: a per-key coordinator override. Fork: the same. Wrapper: rewrite FindCoordinator answers, which does not move the group state kfake keeps and is response patching: rejected. Real Kafka: it has the behaviour.

**Recommended.** An **Unsupported boundary** now, as #57 itself asks. A narrow upstream proposal (a per-group override) is worth drafting **only when** a scenario cannot be serialised; until then it would be speculative. Not a fork.

**Superseded (2026-11-25, ORKA G09, #56).** Scenarios that move one group's coordinator after the Nth request are now blocked on exactly this, and ORKA's own mechanism (rehash repeatedly until the group moved and the others stayed) is not isolated: every intermediate generation is visible to other groups. The patched kfake (`third_party/kfake/PATCHES.md`, patch 4) holds a per-key coordinator override, so the move is native, atomic, chooses its destination and moves no other key; `cluster.mutation.move-group-coordinator` and `...move-transaction-coordinator` are advertised and the global rehash keeps its own meaning. Not offered upstream (nobody has been asked).

### 7. Faithful ISR, replication and storage (#65)

**Current state.** kfake offers some public controls (`SetFollowers`, `ShufflePartitionLeaders`, `MoveTopicPartition`) but simulates no replication. #65 asks for Kafka-visible approximations and says not to promise real ISR, replication or storage correctness.

**Recommended.** An **Unsupported boundary** for faithful behaviour on kfake. What the public calls can express is offered as a **labelled approximation**, one capability per control, each with a contract. Fidelity cases go to **a real Kafka/KRaft backend** through the conformance harness (#26, ADR-0009), which is also where "a second backend behind the same ports" (ADR-0003) is eventually proven. No upstream proposal and no fork: making a simulator replicate is not a small change and not kfake's purpose. A real-Kafka backend is a large, outward-facing undertaking and is **not started by this ADR**.

### 8. `BEFORE_APPLY` request hold with connection-loss detection (#125)

**Current state.** The spike shows a held request is not applied, is processed normally after release, and that `Cluster.Close` does not hang with one held (`spike/lifecycle_test.go`: `TestHeldRequestIsReleasedAndThenProcessed` line 41, `TestCloseWithAHeldRequestDoesNotHang` line 70). A control that returns an error closes the connection before apply (spike `before_apply_test.go`, ADR-0011 "Fault execution"). Nothing is modelled or advertised in production. ADR-0015 open question 8 proposes **discard on loss of the SUT's data-plane connection**, with an atomic resolution and a typed record; binding only on acceptance of that ADR. The kfake control receives no connection.

**Recommended.** **Wrapper over documented kfake controls**: `SleepControl` for the hold (documented: "Control functions are run serially unless you use SleepControl"), the `ListenFn` wrapper for connection loss (it owns the connection and the claim at stage time gives the request its connection), and a KESTREL-owned **single-resolution state machine** around both, so that release, loss and session close resolve once. Discard is realised by returning an error from the woken control, which closes the connection and never processes the request. This needs connection identity (#120) and the release handle (#68) first. It uses no new undocumented kfake property beyond the claim already in route 2.

**Fail closed.** The capability is advertised only if its contract proves that a discarded request is never processed and a release after discard processes nothing. **Both of the following tests are required before `HoldRequest` is advertised**, and neither is assumed: (1) a held request does not block unrelated requests (a non-blocking test), and (2) loss of the SUT's data-plane connection is detected while a request is held (a connection-loss detection test). Open points to be proven by #125: that a held control does not block unrelated requests; and the race where kfake has already read a request from a connection that closes at that instant (ADR-0013, #94: kfake can drop such a request). If either cannot be guaranteed, the capability is **refused**, an explicit boundary, never approximated by letting the request proceed.

### 9. Request-triggered mutation atomicity (#57)

**Current state.** The spike shows that calling `MoveTopicPartition` from inside a control is atomic with the request: kfake keeps servicing admin calls while a control runs and no other request is processed in between (`spike/leader_test.go`, `TestMutateAndAnswerInsideOneControl` line 50; `TestMoveLeaderWhileARequestIsOutstanding` line 90). Outside a control there is no ordering relative to requests in flight. `RuleAction.ApplyMutation` is modelled and mapped but no `fault.<phase>.mutation.*` capability is advertised, so arming is refused (#57). That "an admin call inside a control is atomic" is observed behaviour, not documented contract.

**Recommended.** The **public API called inside a control** (route 3, no kfake change), verified **per mutation kind** as ADR-0015 section 7 requires: a kind is offered only when its contract shows the request then sees the new state. Kinds that kfake only exposes globally (a coordinator rehash) are offered as what they are. The assumption joins the canary (below). Upstream documentation of the guarantee would be welcome and is folded into the route 1 proposal rather than made a separate one.

**Boundary.** A mutation that cannot be shown atomic with its request is not offered as request-triggered; the standalone `cluster.mutation.*` port remains.

### Pinning and canary policy

**What is pinned.** kfake, franz-go and kmsg are pinned in `go.mod` (a pseudo-version, no tags), kfake through the patched copy of `third_party/kfake`, which a bump re-vendors and re-patches (`PATCHES.md`, "Re-vendoring"). The Go version is whatever kfake requires and `go.mod` states (CI reads it). Nothing tracks kfake's head; `go get -u` on kfake is never routine.

**What the wrapper assumes** (each must have a test that fails if it stops being true; the first three exist today, the rest are to be added by the owner issue when the capability is built):

| Assumption | Canary |
|---|---|
| A response is one `Write` with a size and correlation id header; a request is applied before its response is written | `spike/after_apply_test.go` `TestDisconnectAfterApplyThroughTransportWrapper`; `AfterApplyFaultContract` |
| A connection handles one request at a time | `adapter/cluster/transport_test.go` (claim and ambiguity tests), `AfterApplyFaultContract` |
| An admin call inside a control is atomic with its request | `spike/leader_test.go` `TestMutateAndAnswerInsideOneControl` |
| Controls run serially unless `SleepControl`; a held control does not hang `Close` | `spike/lifecycle_test.go` (lines 41, 70, 183, 192); a non-blocking test is added under #125 |
| `RemoveNode` closes only the listener; the controller is fixed at start; a topology change reassigns leaders | `BrokerLifecycleContract`, `ClientRecoveryTest` |
| `CreateTopic` and `DeleteTopic` run outside the request path | `TopicsContract` |

**When kfake changes.** A bump is a **deliberate pull request** that moves the pin and nothing else: it runs the spike tests, the Go race tests and the contract suite against the real sidecar (what CI runs today, `.github/workflows/build.yml`), and the bump is merged only if every canary passes. Because the pin is explicit, a breaking kfake change never reaches a release unannounced: it shows as a failing canary in the bump PR, not in a release.

If a canary fails on a bump, in order: (1) keep the old pin (the sidecar is unchanged); (2) a wrapper adaptation is allowed only if the capability's own contract still passes unchanged; (3) if it cannot be adapted in a bounded time, **withdraw the capability** (it is not advertised, so it is `Unsupported`, never silently weaker; `HonestyCheck` fails the build for an advertised capability without a passing contract) and stay on the old pin, recording why on the owner issue. A pin is reviewed for a bump when a Go or security reason requires it, or at least before each KESTREL release, and the result recorded in the release notes. At runtime the wrapper already **fails closed** on any frame or response it cannot attribute (ADR-0013): an undetected kfake change shows as a failed session, not a wrong pass.

**Fork discipline.** (Applied to the patch set of `third_party/kfake` by the second and third amendments; a fork repository is still not approved.) The patch set is against a recorded upstream commit, kept in this repository and resolved through a `replace`; each patch has an upstream issue or a stated reason it will not be offered; the number of patches was bounded by a cap, which the third amendment removed in favour of the test that a patch must lower the total complexity; it is rebased on the cadence above; the BSD-3-Clause licence and copyright notice stay intact; and the release verification (ADR-0008, `verifyDistribution`) is extended to check what `go.mod` resolved. A fork that is not rebased within its cadence is withdrawn, not left to rot.

**Time bound for upstream.** An upstream proposal that has had no answer after a period fixed when it is approved (eight weeks, set by the G3 review of 2026-11-19; it applies to an upstream proposal once that proposal is separately approved) is treated as declined **for the purpose of choosing the next rung**; it is not closed, and a later upstream change replaces the local mechanism.

### What needs separate approval

This ADR drafts; it does not authorise. Each of these is **outward-facing or large** and needs its own approval before it exists:

- **Any upstream issue or pull request** to kfake or franz-go (routes 1, 3, 4a, and any patch above that would be offered upstream). The proposals are not drafted here as text; drafting them as files is a follow-up under #7 and #90.
- **A fork repository** of kfake or franz-go, or a patch beyond the eight listed above.
- **A second backend**, including a real Kafka/KRaft one (route 7), and the bounded wrapper spike of 4b is the only item here that stays inside the repository and needs no outward step.
- Any **change of an accepted ADR** beyond a pointer to this ADR and the facts the eight patches changed; the rest is reconciled when this ADR is accepted.

Accepting this ADR does not by itself approve any of the above.

## Alternatives considered

- **One strategy for all of kfake** (always fork, or always upstream). Rejected: the limitations differ in size, generality and fidelity; the issue requires a decision per capability.
- **Fork now, to be independent of upstream.** Rejected: the wrapper delivers what a fork would, so a fork adds a maintenance burden and a divergence risk for nothing yet; the criteria for one are recorded instead.
- **Build a second simulator.** Rejected as a route: ADR-0003 and AGENTS.md say the in-memory stub is a test double, not evidence a second simulator is feasible; fidelity needs real Kafka.
- **Bend the domain to kfake** (omit unavailable brokers, make holds synchronous). Rejected: domain contracts are never bent to a backend limitation; the backend refuses.
- **Rewrite Metadata and coordinator responses in the wrapper** to emulate controller election and coordinator moves. Rejected: it is unverified response patching that fabricates what kfake does not do (ADR-0015 section 5).

## Consequences

- Every limitation has a route, an owner and, where no route is justified, an explicit boundary; #7, #90, #91, #57, #58, #65, #120 and #125 can be linked to it and their "blocked on upstream" text replaced when this ADR is accepted.
- The wrapper becomes the most-used mechanism, so its assumptions and canaries are a first-class maintenance cost; the policy above makes that cost explicit.
- Nothing outside the repository is built, proposed or published by this ADR; routes needing approval stay drafts until approved.
- A real-Kafka backend is named as the destination for fidelity cases and is deferred to #26.

## Open questions

1. **Upstream receptiveness** is unknown. The order of the proposals (3 and 4a are the smallest, 1 and 2b the most useful) is a recommendation, not a plan.
2. The eight-week upstream time bound is set (G3 review, 2026-11-19); the patch cap is removed (third amendment).
3. **Block behaviour of a held `Write`** (route 5b) and **non-blocking holds** (route 8): to be established by #58 and #125 respectively before either capability is built.
4. **The wrapper spike for 4b**: whether it is worth running depends on whether ORKA's availability scenarios need more than what #91 offers.
5. **`docs/ARCHITECTURE.md`** ("kfake integration strategy") is reconciled with this ADR on acceptance, not before.

## Implementation notes (C2, #125, #58)

- **Route 8 (`BEFORE_APPLY` hold) holds on the production transport, as the spike predicted, under stated characteristics.** Detection is of a closed or reset connection (never a half-open peer); a hold reorders across connections and, with `SleepOutOfOrder`, a pipelined request behind a held one is applied while it waits; `Cluster.Close` does not hang (the session discards first, which wakes the sleeping control and any blocked write). The race the spike left open (a request kfake read from a connection that closed at that instant) is covered with the production transport and recorder (`TestARequestWhoseConnectionWasResetBeforeItWasHandledIsNeverApplied`): it is held as lost and discarded, never applied. It needed one correction found by repeating it (the frame of a bound request whose connection closes is kept for the hold in the same step as its forgetting).
- **Route 5b (response retention) stalls only its own connection, as the spike showed, and needs no kfake change.** The response is retained inside `tconn.Write` after the transport attributed it; release writes it, a discard returns an error from the write. It inherits the three undocumented properties of route 1, so it stays **experimental on the same terms** (it is covered by the same canary and contract). `PatchResponse` and replacement stay refused.
- **Not established by C2:** TLS or SASL connections (TLS termination came later, ADR-0013), a Fetch hold (kfake's long-poll waiting), more than a few holds at once, behaviour under load.

## Amendment: the backend's own requests (protocol-test capabilities, #56)

**Status:** Accepted with this change, on the owner decision of 2026-11-24 (additive: a backend mechanism, one witness kind, `state.read.transaction-state`; no change to a public contract).

1. **The sidecar may put a Kafka request to its own cluster**, as a client would, where kfake exposes a piece of state or a control only as a request (the state of a transaction is the answer to DescribeTransactions; nothing exported says it otherwise). The answer is the cluster's actual state, never a parallel model, and the mechanism stays behind the backend: no public API asks a caller to manage an internal client. Direct state access is preferred where it is reliable and enough (committed offsets, partition offsets, topology and group state stay as they are).
2. **Origin is established by the backend, not claimed by a client.** The request travels on an in-process connection the backend creates and hands to kfake through the listener's own `Accept` (`adapter/cluster/own.go`, `listener.own`): it never touches a socket, no client can make one, and a `client.id` is never read. The transport marks the connection internal when it creates it. Its request carries a random tag so its bytes are unique, which keeps the byte-identity attribution of every other request (ADR-0013) from becoming ambiguous.
3. **What the system under test must not see.** The request loop is told the request is internal (`Transport.CurrentRequestInternal`) and neither the engine nor an executor looks at it: it is not counted, not matched against a rule, not recorded, not bound to a connection, not held, not answered with an error. Its response is written as kfake produced it (no patch, substitution, advertised host or ceiling) and is not recorded. Its connection has no id, is on no port (no outage, removal or connection rule reaches it) and counts in no connection statistics. The same request sent by a client over a socket is observed as any other (`TestTheBackendsOwnRequestsAreNeverObservedCountedOrAccounted`, with the mutation that removes the engine's guard shown to fail it).
4. **Bounded, cancellable, owned.** One connection serves one request, under `OwnRequestTimeout` and the caller's context, and ends with the cluster. It is issued from the goroutine of a caller (a control call), or from the function a control hands to kfake's `SleepControl`, which kfake runs off its request loop while the request sleeps (controller delegation, ADR-0015 amendment of 2026-11-25), never from inside a kfake callback that runs in the loop, so it cannot deadlock the loop it waits for. The set of requests the backend puts to its own cluster is closed (`tagOwn`): a request joins it with the capability that needs it, and a request that changes state is a mutation of its own with its own capability.
5. **Limits.** A cluster that authenticates its clients (SASL) had no principal for the backend's own connection, so the transaction witness was unavailable there; the amendment below (patch 1) removes that limit, because the own connection is now trusted without being a principal.

## Amendment of 2026-11-24 (second): backend-owned security administration and a patched kfake

**Status:** Accepted with this change, on the owner decision of 2026-11-24 (additive: one mutation, `cluster.mutation.change-scram-credential`, and a bounded patch set; no change to a public contract or to the set of principals a test configures). This is the "narrowly scoped backend dependency extension" the owner authorised; it is the first patch set of this ADR's fork discipline, and it is **not** a general fork.

1. **The decision.** Security state that exists only as a Kafka request (a SCRAM credential: `AlterUserScramCredentials`) is administered by the backend's own request, in the order the owner fixed: direct access to the native store (kfake exports none), then a backend-owned in-process connection with trusted internal authorisation (this), and never a hidden superuser added to the configured principal set (rejected: it would change the principals a test configured and add a credential an outsider could use).
2. **The patch.** kfake authenticates and authorises a connection from state no caller can reach, so the sidecar resolves `github.com/twmb/franz-go/pkg/kfake` through a `replace` to `kestrel-backends/kfake/third_party/kfake`, the upstream source at the pinned pseudo-version without its tests, plus **one patch of three hunks** (`PATCHES.md`, each hunk marked `KESTREL patch 1`): a connection whose `net.Conn` says `KestrelTrusted() == true` starts with SASL complete and passes every ACL check, and has no user. Only the transport's in-process connection implements it, and only for a connection the transport created itself, so a client over a socket is never trusted and the principal set, the superusers and the ACLs are untouched. The credential that changes is kfake's own, so there is no overlay. **Patch 2** adds one exported method, `Cluster.SetController(nodeID)`, run in the cluster's loop like `MoveTopicPartition`: kfake picks its controller at start (the last node) and cannot be told another, and a report of a different controller made by rewriting an answer would claim a cluster that did not change. With it, `cluster.mutation.set-controller` is a native selection: Metadata and DescribeCluster report it, it alone serves CreateTopics, DeleteTopics, CreatePartitions and the other controller-only requests, and the others answer NOT_CONTROLLER (no election is simulated; the controller still cannot be removed, the former one can). The cap for this patch set is **three patches** (two used); the BSD-3-Clause licence and copyright are kept in the directory. It is rebased onto a newer upstream commit or withdrawn, and `verifyDistribution` runs the Go suite against what `go.mod` resolves.
3. **The mutation.** `ClusterMutation.ChangeScramCredential(mechanism, user, password)` replaces the password of a SCRAM principal the cluster already has, for new authentications only: it reads the cluster's own store first (DescribeUserScramCredentials) so it is a rotation and never creates a principal or a mechanism, derives the salted hash in the sidecar (the password is never stored or recorded), and puts the change to the broker that is the controller. Both requests are in the closed `tagOwn` list, unobserved, uncounted and unaccounted like every request of the backend's own. PLAIN is refused. A connection authenticated before the change stays valid. The authority ends with the session.
4. **Evidence.** `ScramRotationContract` (an unmodified Kafka admin client authenticates, holds a connection across the change, reads the cluster's principals, and tries the same administration over the wire as an outsider, naming itself the backend among them) against the sidecar, with `ScramRotationContractBitesTest` (eleven deliberate flaws) and Go tests in `adapter/cluster/scram_test.go` (the hook removed fails them). The password is in no event, error or text (`aPasswordIsInNoEventNoErrorAndNoText`).
5. **Consequences.** The transaction-state witness now works on a cluster that authenticates. The same authority serves any analogous backend-internal security administration within this decision, each as a mutation or witness of its own with its own capability and contract. **Remote exposure is not built:** a mutation reaches the remote API only inside a scenario definition, which must not carry a secret (#205), and the remote topology service is not built; the capability is available to the Java API and the control protocol.

## Third amendment (2026-11-25): request identity from kfake, and the cap removed

**Status:** Accepted by the owner. It refines "Fork discipline" and the second amendment; it changes no evidence guarantee.

1. **The cap is removed.** The limit of three patches is gone. The test for a patch is whether it lowers the total complexity: a small, generic native instrumentation point (an accessor beside one kfake already has) is preferred to a transport workaround that infers what kfake knows. Every patch stays pinned, is documented in `PATCHES.md` with why it is not offered upstream, is regression-tested, and must be suitable for upstream contribution. kfake is not redesigned and no parallel state engine is introduced.
2. **Patch 3 (`Cluster.CurrentRequest`).** kfake gives a control function the identity of the request it handles: the connection, the position among that connection's requests, and the correlation and client ids (`PATCHES.md`, patch 3). The transport attributes by that identity.
3. **What it replaces.** The digest of a request body is no longer used to find a frame. The tolerated ambiguity of ApiVersions and Metadata (#71, #94), the ambiguous-request tracking, the refusal of a transport action for an ambiguous request and the engine's attribution probe are removed from the transport; a request is always attributed to its own connection, or the session fails closed. `RequestObserved.responseAttributionUnknown` stays in the model and the wire (a backend that cannot identify a request may still set it) and this backend never does.
4. **What it keeps.** The transport still observes the response write and the close, because only the write proves what reached the socket (`ResponseWritten`, `ConnectionClosed`, ADR-0013). Identity says which request; the writer says what was written to the socket (never what the peer received).
5. **Consequences.** Concurrent byte-identical requests from separate connections are covered (`ApiVersions` and `Fetch`, with a negative control), no client configuration has to differ to avoid ambiguity, a hold on Metadata is attributable on its own footing (and ApiVersions stays unheld only because the backend's own probes send it), and the structural limit recorded against ORKA in the traceability record is lifted.

## Amendment: patch 5, a parked Fetch is given to the controls that ask for it again (2026-11-26, ORKA F-FETCH-1, #56)

**Status:** Accepted with this change; within the fork discipline above (the cap on the number of patches was removed on 2026-11-25). `Cluster.ControlKeyOnWake` and `Cluster.Woken` (`PATCHES.md`, patch 5) let the engine give a long-poll Fetch that woke to the rules that were armed after it arrived and ask for it (ADR-0005 amendment, ADR-0015 amendment of the same date), so a session error (70, 71, 106) can replace the answer to a Fetch that was parked when the rule was armed. Why not a wrapper: rewriting the answer after kfake formed it would keep two sources of truth for what a Fetch answered, and the instrumentation is two calls. Regression: `adapter/control/pending_fetch_test.go` and `PendingRequestContract`. Not offered upstream; nobody has been asked.

## Amendment: patch 6, a connection its owner opens for a principal that already authenticated (2026-11-26, pre-merge review R01, #56)

**Status:** Accepted with this change; within the fork discipline above. `RequestInfo` gains `Authenticated`, `User` and `Host`, and a connection that has the method `KestrelPrincipal` is served as that principal and authorised by every ACL check (`PATCHES.md`, patch 6), so that controller delegation (ADR-0015 amendment) hands the controller the client's identity instead of the backend's trusted one. Why not a wrapper: checking the ACLs of the four delegated APIs in the sidecar would be a second copy of kfake's authorisation, with its own drift; the instrumentation lets the controller's own handlers decide. Regression: `adapter/cluster/delegation_auth_test.go`. Not offered upstream; nobody has been asked.

## Amendment: patch 7, the protocol kfake holds for a group (2026-11-26, pre-merge review R03, #56)

**Status:** Accepted with this change; within the fork discipline above. `GroupInfo.Type` (`PATCHES.md`, patch 7) exposes the protocol kfake itself holds for a group, so the state witness `state.field.group-state.protocol` reads it instead of inferring it from observed requests. A rejected ConsumerGroupHeartbeat therefore changes nothing in the witness. Regression: `adapter/cluster/group_protocol_native_test.go`. Not offered upstream; nobody has been asked.

## Amendment: patch 8, an administrative call does not wait for a loop that has stopped (2026-11-26, pre-merge review R10, #56)

**Status:** Accepted with this change; within the fork discipline above. `admin` reports whether its function ran (`PATCHES.md`, patch 8): nil is executed, `ErrStopped` is not executed because the cluster had been told to stop, and every exported mutator returns it, so no native mutation succeeds silently after the loop stops; the adapter maps it to `ErrClosed`, bounds the reads of broker state that can wait for a loop that does not answer (`MaxPendingStateReads`), and reports a read that finished after the stop as `ErrClosed`, never as an empty answer. `Done` means the cluster was told to stop, not that its loop has returned. Regression: `adapter/cluster/state_read_lifecycle_test.go`. Not offered upstream; nobody has been asked.
