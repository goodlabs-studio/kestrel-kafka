# ADR-0015: The fault model

**Status:** Proposed (#119). It refines ADR-0003 (phases and atomic local execution), ADR-0004 (capability ids), ADR-0005 (matching and counting), ADR-0006 (events), ADR-0011 (the refused-fault sentence) and ADR-0013 (the transport view). It extends them additively, with **one intentional exception**: `ReturnError` on a request with no response (`acks=0` Produce) is no longer executed as a disconnect (section 8; ADR-0011; implemented under #56). Every other extension is additive and listed below.

**Implementation:** Planned. Nothing in this ADR is implemented. Today the backend honours before-apply error answers and disconnects on Produce, the loss of the acknowledgment of an applied Produce, and observe-only rules. Every other cell of the matrix below is refused with the missing capability ids, as it is now.

## Context

KESTREL has grown fault support one case at a time: before-apply Produce errors, a before-apply disconnect, and (ADR-0013, experimental) the loss of an applied Produce's acknowledgment. Seven open issues (#56 to #60, #63, #68) each extend the faults along a different axis and each describes its own semantics. The first substantial consumer, the ORKA protocol tests, adds cases that none of them yet express: holding or delaying responses, request-conditioned leader movement, `OffsetCommit` failures, and faults that need real broker state (`UNKNOWN_PRODUCER_ID`, #63).

The integration spike (#118) showed that the existing model **works for its first real consumer**: matching, applying, suppressing the response, closing the connection and observing the retry all behaved as the ADRs say. It also showed where the model stops: nothing says what "applied" proves, the three ways a response can be withheld have no shared vocabulary, a synthetic error and a broker-induced one are indistinguishable in the model, and an unsupported combination is only refused where someone remembered to write the refusal.

This ADR settles the model before the families are extended independently. ORKA tests are the source of cases the model must express. No ORKA concept (`BoundaryResidue`, `GuardScenario`, its trace) is part of it.

## Decision

### 1. A fault is four things

A rule is **matching + execution point + action + required evidence**. All four are typed data, armed ahead of traffic; the engine is never in the request path (ADR-0003).

| Dimension | Existing vocabulary | Settled here |
|---|---|---|
| Matching | `RequestSelector` (API, topic, partition, `Occurrence`) | Extensible by typed, capability-gated predicates (section 4). Counting is ADR-0005, unchanged: requests, never entities. |
| Execution point | `RequestPhase` | Three request phases, now defined by what each **guarantees** (section 2). Transport delivery is an observation point, not a fault phase. |
| Action | `RuleAction` | A small closed set; the response-phase actions are one family (section 3). |
| Evidence | `ScenarioEvent`, state witnesses (#62) | What a fault must be able to prove, and the rule that a fault whose evidence the backend cannot record is not advertised (section 6). |

### 2. Execution points: defined by guarantees

The names stay. What changes is that each has a stated guarantee, which a backend must be able to **substantiate** or must refuse the phase:

| Point | Guarantee | The client's view while the rule acts |
|---|---|---|
| `BEFORE_APPLY` | The request has had **no effect** on broker state. | Whatever the action decides; a later phase for the same request never runs if the action answers or closes. |
| `AFTER_APPLY_BEFORE_RESPONSE` | Request processing has completed (any broker-state effects of the operation have occurred; that it took effect is the evidence of section 6, not implied by the phase). **No response has been written to the client.** A genuine response **may already exist** (kfake has built it); the phase promises no access to its content. | An action may answer with a synthetic reply, or suppress the response (drop) and close. |
| `BEFORE_SEND` | Request processing has completed, a genuine response exists **and the backend has a supported interception point** at which its content can be inspected, held, replaced or patched before it is written. | An action may withhold, delay, replace or patch that response. |
| *Delivery* (not a fault phase) | The response frame was completely written (`ResponseWritten`), which does **not** mean the client received it (ADR-0006). | Faults after this point are **connection faults** (close after a delivered response, half-open, truncation): #60, keyed on connection events and needing connection identity (#120). |

`BEFORE_SEND` and `AFTER_APPLY_BEFORE_RESPONSE` are indistinguishable to a client for a plain synthetic error answer on a state-changing request (the state changed in both and the client sees the error). They differ not in whether a genuine response exists but in whether the backend gives **supported access to its content** (suppressing a response is not manipulating it), which matters for holding, replacing and patching: **freezing a response before a state transition** (ORKA's "stale response") is `BEFORE_SEND`, because the content was fixed when the response was generated; deferring the request itself (`BEFORE_APPLY` hold) defers the **state change and so the content**. The existing after-apply fault is the suppression case: kfake processes the request and builds the response, and the transport wrapper discards it at write time and closes the connection (ADR-0013; `adapter/cluster/transport.go`, `tconn.Write`). That needs no access to the content, so it is an `AFTER_APPLY_BEFORE_RESPONSE` capability. `tconn.Write` does receive the encoded response bytes (and already decodes response errors), so access to the bytes is not what is missing. What kfake lacks today is a **contract-backed mechanism to retain, release, replace or patch** a response safely (ordering, lifetime, correlation, failure paths). Until a backend has one, it advertises no `BEFORE_SEND` cell and **refuses** it: a limitation of the backend, not of the phase. Whether a transport-wrapper extension is sufficient for some cells is for #121 to establish. It never maps `BEFORE_SEND` onto another phase.

The three-valued phase enumeration is kept. Further phases are added only when a scenario needs a distinction a backend can substantiate.

### 3. Actions: a closed set, one withholding family

| Action | Meaning | Valid at |
|---|---|---|
| `ReturnError(code)` | **Synthetic** reply: the backend fabricates an error response. State is not changed by the action itself. | any phase |
| `DisconnectConnection` | Close the connection the request arrived on. | any phase |
| `Observe` | Count and record a match; apply nothing. | request arrival |
| `ApplyMutation(m)` | Apply a cluster mutation **atomically** at the phase (section 7). | `BEFORE_APPLY`, `AFTER_APPLY_BEFORE_RESPONSE` |
| *proposed* `WithholdResponse(release, closeAfter)` | Do not write the response yet. `release` is **never** (drop), **on signal** (a typed handle held by the consumer) or **after a bound** (timed). `closeAfter` closes the connection when it is dropped. | `AFTER_APPLY_BEFORE_RESPONSE` (**drop** only: it needs no access to the content), `BEFORE_SEND` (any release: holding or delaying retains the content) |
| *proposed* `HoldRequest(release)` | Delay the **processing of the request**; the broker has not acted, so state and the eventual content are not yet determined. Same `release` kinds. Distinct from `WithholdResponse`, which delays or prevents delivery after processing. | `BEFORE_APPLY` |
| *proposed* `PatchResponse(patch)` | Replace fields of the genuine response by a **typed** patch, never a free-form byte edit (#59). | `BEFORE_SEND` |

**One notion of "response withheld".** Today's `DisconnectConnection` at `AFTER_APPLY_BEFORE_RESPONSE` *is* `WithholdResponse(never, closeAfter = true)` (suppression, no content access); it keeps its capability id (`fault.after-apply-before-response.disconnect.api-0`) and its contract, and the new action's capability for the same cell is an alias, not a second mechanism. Hold and delay are the same action with a different `release`:

- **Delay is not its own action.** A timed delay is `WithholdResponse(after a bound)`. It is the one non-deterministic release (it depends on a clock), so its contract asserts bounds, never exact interleavings, and a scenario that needs a deterministic order uses a signalled release.
- **Hold stays a rule action armed ahead of traffic**, with a typed handle returned by `arm` (#58, #68). `WaitFor` stays observation-only (#13): it never holds anything.
- **Same-connection ordering.** kfake answers one connection's requests in order, so a withheld response blocks later requests on **that connection**. This is a backend property, stated in the capability's contract and surfaced to the consumer (a scenario that needs a request to overtake a withheld one drives it over another connection); it is a limit to report, not hide.

### 4. Matching: typed predicates, refused when unsupported

`RequestSelector` may grow typed predicates (API version range, group id, member id, transactional id, topic id, connection (#120), and a small set of request fields), **never** closures. A backend advertises each predicate **per API** (`fault.match.<api>.<predicate>`, built from numeric ids as in ADR-0004). A selector whose predicate the backend cannot evaluate for that API is refused at arm time, as ADR-0005 already does for topic and per-partition rules on an API without an extractor. Overlapping rules: see section 8.

### 5. Fault mechanism versus error origin

Two questions are kept apart, because one classification cannot answer both.

**Mechanism: how the fault is introduced.** Every action has exactly one:

| Mechanism | Meaning | Actions |
|---|---|---|
| Response injection | The backend fabricates or modifies a Kafka response. | `ReturnError`, `PatchResponse` |
| Transport interference | Delivery is suppressed, delayed or interrupted; the response, if any, is the broker's own. | `WithholdResponse`, `DisconnectConnection` |
| Request scheduling | Processing of a request is held or delayed. | `HoldRequest` |
| Broker-state mutation | A cluster mutation changes broker state so that later processing behaves differently. | `ApplyMutation` |

The existing after-apply Produce fault is transport interference: KESTREL suppresses a **genuine** response and closes the connection; it fabricates nothing. `Observe` introduces no fault.

**Error origin: where a Kafka error response came from, where there is one.** *Synthetic* (the backend fabricated it: `ReturnError`, or a patch that sets an error) or *broker* (the broker's own logic produced it, for instance after a state mutation). It is absent when the fault yields no error response (a drop, a hold, a disconnect). `FaultApplied` records the **mechanism** always and the **error origin** only for response injection (`ReturnError`, `PatchResponse`), where the backend knows it when the rule executes; for a mutation the broker's origin is shown by the absence of a fabricating `FaultApplied` and by the `ResponseWritten` the request causes; neither is a two-valued flag over all actions.

Capability ids keep their families: `fault.<phase>.error.<api>.<error>` (response injection, synthetic origin; labelled synthetic wherever the issue or contract names it, #56), the withholding and patch families, and `fault.<phase>.mutation.<api>.<kind>`, where `<kind>` names the state change (for example `expire-producer-state`). For a mutation the client's error comes from the broker's own logic, so its `ResponseWritten` is caused by the request, **not** by a `FaultApplied` that fabricated it; the `FaultApplied` records the mutation.

Returning error code 59 (`UNKNOWN_PRODUCER_ID`) is therefore **not** equivalent to producing the state that causes it, and is never advertised as such: `fault.before-apply.error.api-0.code-59` is response injection with synthetic origin; the genuine fault needs a mutation kind that a backend can honour and is owned by #63. A backend that can do only the synthetic one **refuses** the genuine one; a scenario that asks for the genuine one is `Unsupported`, never run with the synthetic substitute.

### 6. Evidence: what each record is allowed to prove

ADR-0006's events stay as they are. The model fixes **what each may be used to prove**, separating *processing completed*, *operation applied* and *state witness* (whether the first two are separate event types or one record with a field is decided in #62), and adds the records the response-phase actions and applied evidence need. New records are proposed; they are listed under "Changes it needs".

| Record | Proves | Does not prove |
|---|---|---|
| `RequestObserved` | The request reached the backend's request loop and got its identity. | That it was processed. |
| `RuleMatched` | The Nth occurrence was reached for a scope key. | That an action ran. |
| `FaultApplied` | The rule's action **executed at its phase**, by kind and (new) by mechanism, and by error origin where an error response is involved (section 5). | That the request's effect on state was a particular one. |
| *proposed* processing completed | The backend **finished handling** the request, whatever the outcome (it may have answered with an error and changed nothing). | That the operation took effect. |
| *proposed* `OperationApplied` | The backend can **substantiate that the specified operation took effect**, under an explicit, API-specific evidence contract (for Produce: the log-backed contract that already substantiates the after-apply fault). It states what that evidence is. A response having been generated is **never** sufficient by itself. | A particular log or state result beyond the contract, durability, or what the log holds now. |
| *proposed* `ResponseWithheld` / `ResponseReleased` | A withheld response and, for hold or delay, its release. Positive evidence of suppression, so a live trace need not infer it from an absent `ResponseWritten`. | That the client noticed. |
| `ResponseWritten` | A complete frame was written (not received). | |
| `ConnectionClosed` | A connection closed, and why; names the faulted request when a fault closed it. | |
| **State witnesses** (#62) | The state **now**: log end offset, batch contents, producer state, each with its **provenance and ordering relative to events**. | The history that led to it. Unsupported witnesses **fail closed** (`CapabilityMissing`) and are never inferred from weaker observations. |

Events and witnesses are **different evidence with different semantics**. "The fault applied and the acknowledgment was lost" is shown by events. "The record is in the log exactly once" is shown by a witness. A scenario that needs both requires both capabilities; having one never stands in for the other. The spike read the log's end offset with a Kafka `ListOffsets(latest)` over the data plane, which is an offset observation whose meaning depends on the request and the isolation level; it is useful, but is **not** physical-log inspection and does not replace the witness.

**A fault is advertisable only together with the evidence that makes it attributable.** Every fault cell lists the observation capabilities it needs (always `observation.event.fault-applied`; for withholding also the response events; for after-apply also the applied evidence, once it exists). `HonestyCheck` is extended so a backend advertising a fault cell without those observation capabilities fails the build, as one advertising a capability without a contract does today.

### 7. Atomicity and request-triggered mutation

A rule executes atomically at one phase of one request inside the backend (ADR-0003, ADR-0005); the engine is never in the request path and no call leaves the process. A request-triggered mutation (#57) is therefore only possible where the backend can perform the mutation **within its request loop without calling out**; otherwise the cell is refused. Whether kfake can (for example moving a leader as the Nth Produce arrives, so that the request then sees the new leader) is **not assumed**: it is verified per capability by #57 and decided per capability by #121. A mutation that cannot be atomic with the request is not offered as a request-triggered one; the standalone mutation port (`cluster.mutation.*`) remains available.

### 8. Composition and conflicts

- **Observe-only rules never conflict**: any number may match one request; each yields its own `RuleMatched`.
- **At most one acting rule executes per request, regardless of phase** (today's behaviour: the session keeps a single pending fault per request). When several acting rules match one request, the **earliest armed** one is selected, whatever phases the rules declare: a rule at an earlier phase does **not** take precedence over a rule armed earlier for a later phase. All matching rules count the occurrence and record `RuleMatched`; only the selected rule may record `FaultApplied`, and its action executes at its declared phase. A matched rule that did not execute is visible, never silent (ADR-0006).
- **Executing several actions at different phases of one request is composition**, and needs explicit semantics (an atomicity scope, ordering, evidence). It is deferred, with no design in this ADR.
- **A weaker simulation is never substituted.** The cell asked for is the cell honoured, or the rule is refused.
- **`ReturnError` on a request that has no response (`acks=0` Produce) is not executed as a disconnect.** An error cannot be delivered to such a request and an unsolicited frame would desynchronise the client, so the requested fault **cannot be executed**: it is never reported as applied (`FaultApplied` does not claim `ReturnError`), no Kafka response is written, and the scenario fails explicitly. Where the matching can exclude `acks=0` the combination is validated at arming; otherwise meeting such a request at execution time is a failure of the run, an `InfrastructureError` under ADR-0004 (a capability failure discovered after negotiation succeeded), never a silent change of action. Closing the connection for safe cleanup, if needed, is not recorded as the requested fault.
- **This intentionally changes an accepted contract and is not additive.** ADR-0011 (Fault execution) documents the current behaviour, executing and recording it as a disconnect, and a regression test in `adapter/control/server_test.go` asserts it. The implementation, the test change and the ADR-0011 amendment belong to #56; until that lands, ADR-0011 remains the accurate description of the code.

### 9. Capability negotiation

The required capabilities of a rule are **derived** (ADR-0004), now including its matching predicates and its evidence:

```text
fault.arming
+ the cell:            fault.<phase>.<action-family>.<api>[.<detail>]
+ each new predicate:  fault.match.<api>.<predicate>   (topic and partition stay under ADR-0005's extractor refusal and get no ids; Observe is fault.observe.<api>, not phase-qualified)
+ the evidence:        observation.event.* (and witnesses, when asserted)
```

At scenario preflight a miss is `Unsupported(PREFLIGHT)`, at runtime arm time `CapabilityMissing`, as today. Refusing covers an unsupported API, version, field placement, execution point, action or evidence: none is dropped, narrowed or mapped to a neighbour. `FaultCapabilities.required` keeps throwing for an action without a mapping; a new action ships with its mapping and its contract in the same change.

### 10. The matrix

Status is for the kfake backend today. "Refused" means the ids are not advertised and a rule needing them is refused with the missing ids.

| Cell (phase x action) | Status | Owner |
|---|---|---|
| `BEFORE_APPLY` `ReturnError` on Produce (codes 3, 6, 7, 10, -1) | Implemented | #56 (generalise to other APIs and codes) |
| `BEFORE_APPLY` `DisconnectConnection` on Produce | Implemented | #56 |
| `AFTER_APPLY_BEFORE_RESPONSE` `DisconnectConnection` = withhold(never)+close on Produce | Implemented, experimental (ADR-0013, #7) | #7 (qualification), #121 (route) |
| `Observe` on Produce (`fault.observe.api-0`) | Implemented | none |
| `Observe` on other APIs | Refused (the capability is advertised for Produce only) | #56 |
| `AFTER_APPLY_BEFORE_RESPONSE` `ReturnError` (synthetic) | Refused; semantics settled here | #56 |
| `BEFORE_SEND` `ReturnError` (replace the genuine response) | Refused; semantics settled here | #58 |
| `BEFORE_SEND` `WithholdResponse` (hold on signal, delay, drop) | Refused (needs a contract-backed retain/release/replace mechanism; the wrapper sees the bytes but has none, #121) | #58 (with #68 for the handle) |
| `BEFORE_APPLY` `HoldRequest` (hold on signal, delay) | Refused | #125 (capability-gated; uses #68 for the handle); must not block unrelated request processing |
| `BEFORE_SEND` `PatchResponse` | Refused | #59 |
| `ApplyMutation` at `BEFORE_APPLY` / after apply | Refused | #57 |
| Broker-state-mutation faults (`mutation.<api>.<kind>`, e.g. `expire-producer-state`) | Refused | #63 |
| Matching predicates beyond API, topic, partition (group, member, transactional id, version, connection) | Refused | #56; connection: #60, needs #120 |
| Connection faults after delivery (close after response, half-open, truncation) | Refused | #60 |
| `ResponseWithheld`, `ResponseReleased` | Not recorded / not advertised | #58 |
| processing completed, `OperationApplied`, state witnesses | Not recorded / not advertised | #62 |
| Bounded fault-fired / event wait; hold release handle | Not offered | #68 |

### 11. Worked examples

1. **After-apply Produce loss (the existing, spiked case).** Rule: Produce on `t/0`, `Occurrence(1, TOPIC_PARTITION)`, `AFTER_APPLY_BEFORE_RESPONSE`, `DisconnectConnection`. Capabilities: `fault.arming`, `fault.after-apply-before-response.disconnect.api-0`, `observation.event.fault-applied`, the response and close events. Events for the lost request: `RequestObserved`, `RuleMatched`, (proposed `OperationApplied`), `FaultApplied`, (proposed `ResponseWithheld`), `ConnectionClosed(FAULT)`, **no** `ResponseWritten`. The retry is a new request carrying the same producer id, epoch and base sequence. That the record is in the log once is a **witness**, not an event (spike: `ListOffsets` over the data plane, until #62 exists).
2. **Error 59, synthetic versus genuine.** *Synthetic:* `BEFORE_APPLY`, `ReturnError(59)` on Produce: capability `fault.before-apply.error.api-0.code-59`; the broker's producer state is intact, so the client sees 59 for a producer the broker still knows. *Genuine:* `ApplyMutation(expire-producer-state)` at `BEFORE_APPLY` of the Nth Produce (or as a standalone mutation before it): capability `fault.before-apply.mutation.api-0.expire-producer-state`; the broker's own logic answers 59 and a later `InitProducerId` yields a new identity; `ResponseWritten.error = 59` is caused by the request, not by a fabricating `FaultApplied`. A backend with only the first refuses the second.
3. **`OffsetCommit` failure.** `BEFORE_APPLY` `ReturnError(COORDINATOR_NOT_AVAILABLE)` on api-8 selected by group id (`fault.match.api-8.group-id`, `fault.before-apply.error.api-8.code-15`): the offset is **not** committed. The ambiguous variant, `AFTER_APPLY_BEFORE_RESPONSE` `ReturnError` on api-8, commits the offset and tells the client it failed (synthetic reply after a real application); a witness of the group's committed offset shows which happened. Both are refused until api-8 has a request extractor (ADR-0005 consequence) and the cells exist.
4. **Held or delayed response.** `BEFORE_SEND` `WithholdResponse(on signal)` on a Fetch: the genuine response is generated and its **content frozen**; a second connection's request overtakes it; the consumer releases the handle (or, for a delay, a bound expires); `ResponseWithheld` then `ResponseReleased`, then `ResponseWritten`. Holding the **request** at `BEFORE_APPLY` (`HoldRequest`) is a different operation: it defers processing, hence the state change and so the content: a different scenario with a different cell and action. Both stated limits apply (same-connection ordering; timed release asserts bounds only).
5. **Request-conditioned leader movement.** `ApplyMutation(move-leader)` at `BEFORE_APPLY` of the Nth Produce on `t/0`: the request then finds the new leader, and the **broker** answers `NOT_LEADER_OR_FOLLOWER`; broker-state mutation with broker error origin, so `FaultApplied` records the mutation and the error is organic. Needs atomic execution in the request loop (section 7): verified by #57, otherwise refused. The unconditional form is the existing `cluster.mutation.move-leader`.

## Changes it needs

None are made by this ADR.

**Domain** (`kestrel-domain`): the `WithholdResponse` and `PatchResponse` actions and their release and patch types; typed selector predicates; a mechanism (response injection, transport interference, request scheduling, broker-state mutation) and, for response injection only, an error origin (synthetic) on `FaultApplied`; a broker origin is inferred from the mutation and `ResponseWritten.error`; processing-completed and `OperationApplied` evidence (representation decided in #62); the `ResponseWithheld` and `ResponseReleased` events; capability id families `fault.match.*` and the response-phase cells in `FaultCapabilities`; a typed release handle and bounded wait on the arming result (#68). Each addition is additive. **Go backend:** `kestrel-backends/kfake/adapter/capability/capability.go` and `session.Required` hard-code the Java id scheme and need the new cells; new `ClusterMutation` kinds (for example `expire-producer-state`) belong to #63.

**Contracts and enforcement:** the `HonestyCheck` rule in section 6; contracts for each new cell, per ADR-0004; negative contracts (an unsupported API, version, predicate, phase or evidence is refused and never degraded); the control protocol (ADR-0010) carries the new actions and events, with absent staying absent for a non-JVM consumer (#54).

**Existing ADRs** (updated only on acceptance): ADR-0003 (phase guarantees), ADR-0004 (the extended id families), ADR-0005 (typed predicates on `RequestSelector`), ADR-0006 (the new records), ADR-0011 (the matrix replaces the sentence on refused faults), ADR-0013 (its "Not done" faults get owners). Each carries a note that it is refined by this ADR while it is Proposed.

### Changes to issues #56 to #63 and #68

| Issue | Change once this ADR is accepted |
|---|---|
| #56 | Owns **synthetic** error injection, the predicate extension and the `acks=0` change (refuse instead of substituting a disconnect: implementation, regression test, ADR-0011 amendment); labels itself synthetic; owns the after-apply error answer (the cell settled in section 10); gated on #63 for genuine `UNKNOWN_PRODUCER_ID` as before. |
| #57 | Adopts section 7: request-triggered mutation only where atomic in the loop, verified per capability; per-capability route decided in #121. |
| #58 | Becomes the **response-phase** issue: `WithholdResponse` (hold, delay, drop) with its events `ResponseWithheld` and `ResponseReleased` (emission, ordering, correlation, contracts, within ADR-0006's ordering and causality) and `BEFORE_SEND` error replacement, with the one-mechanism rule and the same-connection limit; depends on #68 for the release handle. `HoldRequest` (request scheduling) is **not** part of it: #125. |
| #59 | Remove the stale "#45 owns before-send faults"; owns only `PatchResponse` at `BEFORE_SEND`, typed patches, built on #58's phase. |
| #60 | Owns **connection** faults after delivery (not request phases) and connection selectors; needs #120 for the connection-scoped part. |
| #61 | None (done); its typed fields are the matching and evidence baseline. |
| #62 | Owns processing-completed evidence, `OperationApplied` semantics, `acks`, and the state witnesses with provenance; confirms events and witnesses are separate evidence. |
| #63 | Owns the **broker-state-mutation** (broker error origin) `UNKNOWN_PRODUCER_ID` and the mutation kinds behind it. |
| #68 | Owns the typed release handle and the bounded, race-safe fault-fired / event wait. Multi-fault composition beyond one acting rule per request stays deferred here, with no design in this ADR. |

These are recorded here and as comments on the issues; their bodies change when the ADR is accepted, and follow-up issues are created then, not before.

## Open questions

1. **`OperationApplied` on kfake.** Response generation is not evidence of application (a broker can answer with an error without applying). Recommendation: record it only where there is an application hook or API-specific evidence strong enough (Produce has the log-backed contract); otherwise refuse the evidence and say so. Whether that needs an upstream hook is #121.
2. **Timed release (settled).** Kept as a `WithholdResponse` release kind (section 3): bounds-only assertions, bounded resource use, cancellation and cleanup. Implementation details: #58.
3. **Acting-rule conflicts.** The earliest-armed rule wins (current behaviour). Whether to refuse statically overlapping rules at arm time, where that is decidable, is open. Recommendation: keep earliest-armed-wins by default; an optional strict mode may reject provably conflicting rules, with no change to default semantics.
4. **Capability-id spelling** of the response-phase cells and of `HoldRequest`. (Settled in section 3, not open: `WithholdResponse` is one family for drop, signalled release and timed release; `HoldRequest` is a distinct action, implemented under #125 (capability-gated), which must not block unrelated request processing, or the backend refuses the capability.)
5. **Predicate set.** Which request fields beyond API, topic, partition and the listed identifiers are worth a typed predicate; each is added by a scenario that needs it, not speculatively.
6. **Same-connection hold (settled).** A capability characteristic wherever it affects scenario correctness (sections 3 and 10), not documentation only. How it is surfaced: #58 (response holds) and #125 (request holds).
7. **kfake routes (#121)** per cell: which refused cells are reachable by upstream contribution, a maintained fork, a wrapper (as ADR-0013) or a capability boundary.
8. **Connection loss of a held request (proposed decision; binding only when this ADR is accepted).** A request held at `BEFORE_APPLY` (`HoldRequest`) is not processed and has changed no broker state. **Proposed first contract: discard on connection loss.**
   - If the Kafka data-plane connection that carried the held request is definitively lost, the backend discards the request without processing it, and it can never be released for processing afterwards. The connection is the **SUT's Kafka connection**, not a harness's control connection: losing a control connection never destroys a session or cancels its holds.
   - Explicit release and connection loss race **atomically**; exactly one terminal resolution wins, and a release attempted after a discard returns the established discarded result and processes nothing. If release wins first, processing resumes and its effect is not presumed: *released for processing* is not *applied* (the request can still fail without changing state). A session that closes with an unresolved hold discards it during cleanup.
   - The resolution is a typed, request-correlated record (provisionally `RequestHoldResolved`, name to be settled with the ADR-0006 vocabulary) carrying the hold, request and connection identities, the terminal resolution (discarded or released for processing) and its cause. `ResponseWithheld` and `ResponseReleased` cannot represent a request discarded before processing. #125 owns defining it.
   - A backend that cannot reliably detect connection loss, or cannot guarantee non-processing after discard, **does not advertise** the capability (fail closed). The guarantee begins at the backend's atomic resolution, not at the moment a harness stops its SUT, so a test that relies on non-application waits for the discard resolution first.
   - This is a deliberate contract for deterministic fault injection, not a claim about what a real broker does. A *continue processing after disconnect* behaviour is a different scenario (an ambiguous request outcome) and would be a separately advertised capability; it is not needed yet.
   - After-apply and response holds are unaffected (request processing has already completed; this does not establish that a mutation succeeded). Workflow W20 requires discard.
   - Dependencies: #68 (race-safe hold control and its handle) and #120 (connection identity). Tracked in #125.

## Consequences

- The seven fault issues share one vocabulary and cannot define three notions of a withheld response.
- A consumer can tell a fabricated reply from a broker's own failure by capability id and by event, so an `UNKNOWN_PRODUCER_ID` test cannot pass on the synthetic stand-in.
- "Applied" has a stated meaning at each strength, and events never stand in for state.
- The set of capability ids grows with each cell, by design (ADR-0004); contracts grow with it.
- Some cells may stay capability boundaries for kfake (section 7, #121). That is a valid outcome, reported and not hidden.
