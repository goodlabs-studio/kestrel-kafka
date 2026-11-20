# ADR-0015: The fault model

**Status:** Accepted (#119), after the A1 review and the correction of the frame-lifecycle wording of section 3a (2026-11-19). It refines ADR-0003 (phases and atomic local execution), ADR-0004 (capability ids), ADR-0005 (matching and counting), ADR-0006 (events), ADR-0011 (the refused-fault sentence) and ADR-0013 (the transport view). It extends them additively, with **one intentional exception**: `ReturnError` on a request with no response (`acks=0` Produce) is no longer executed as a disconnect (section 8; ADR-0011; implemented under #56). Every other extension is additive (before the first stable release, ADR-0008; the sealed-type rule after it is flagged in `docs/design/api-audit-and-principles.md`) and listed below.

**Review:** amended after the A1 review (#119): the hold-resolution contract is in section 3a, the acting-rule order is settled (section 8), and the settled questions moved out of the open list. Accepting this ADR accepts the discard-on-connection-loss contract of section 3a. `acks=0` behaviour is unchanged until #56 implements section 8 and amends ADR-0011.

**Implementation:** Partial. **C1 (#56):** the earliest-armed rule decides among overlapping acting rules and the others are only matched (section 8, pinned by the Go test and `OffsetCommitFaultContract`); the `acks=0` change of section 8 is implemented (ADR-0011 amended); the first predicate beyond API, topic and partition, `fault.match.api-8.group` (section 9), and typed before-apply errors on OffsetCommit are advertised behind their contract. The fault lifecycle of #68 is implemented: the typed fault handle with hit counts and a bounded, race-safe wait, `disarmAll` and residual checks (a failed arm, including one that throws with its effect unknown (the rule may be installed), is rolled back with a disarm by the caller's rule id or stays reported as potentially residual until a disarm returns, and `disarmAll` waits, bounded, for an arm in flight; the ledger covers only rules armed through the lifecycle, never one armed through the raw port), restoration of what a run armed, and the outcome mapping of a fault the scenario arms (ADR-0004, ADR-0012). `FaultWait` and `FaultState` are provisional before 1.0 (`Released` means the handle stopped listening, not that the event did not happen). **C2 (#125, #58, #143) implements the hold actions and their resolution contract on kfake, behind a generic contract:** `HoldRequest` (`fault.before-apply.hold.api-N.signal`, release on signal) and `WithholdResponse` (`fault.before-send.withhold.api-N.signal`) for Produce and OffsetCommit, one terminal resolution per hold by one compare-and-set (section 3a rules 1 to 5 and 7), `RequestHoldResolved`, `ResponseWithheld` and `ResponseReleased`, the typed release (`FaultInjectionPort.release`, `FaultHandle.release` and `waitResolved`, a `ReleaseHold` step) and the acceptance scenarios 1 to 8 that apply (`HoldContract`, `HoldContractBitesTest`, the Go end-to-end tests). **Not implemented:** release after a bound (only release on signal is offered), `WithholdResponse` at `AFTER_APPLY_BEFORE_RESPONSE` and any hold on another API (refused with the exact ids), `BEFORE_SEND` error replacement and `PatchResponse`, `OperationApplied` and processing-completed evidence, mechanism and origin on `FaultApplied`, and the remote surface of holds (the host does not map them). Today the backend honours before-apply error answers and disconnects on Produce, the loss of the acknowledgment of an applied Produce, and observe-only rules. Every other cell of the matrix below is refused with the missing capability ids, as it is now.

## Context

KESTREL has grown fault support one case at a time: before-apply Produce errors, a before-apply disconnect, and (ADR-0013, experimental) the loss of an applied Produce's acknowledgment. Seven open issues (#56 to #60, #63, #68) each extend the faults along a different axis and each describes its own semantics. The first substantial consumer, the ORKA protocol tests, adds cases that none of them yet express: holding or delaying responses, request-conditioned leader movement, `OffsetCommit` failures, and faults that need real broker state (`UNKNOWN_PRODUCER_ID`, #63).

The integration spike (#118) showed that the existing model **works for its first real consumer**: matching, applying, suppressing the response, closing the connection and observing the retry all behaved as the ADRs say. It also showed where the model stops: nothing says what "applied" proves, the ways a response can be withheld (drop, hold, delay) have no shared vocabulary, a synthetic error and a broker-induced one are indistinguishable in the model, and an unsupported combination is only refused where someone remembered to write the refusal.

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
| *proposed* `HoldRequest(release)` | Delay the **processing of the request**; the broker has not acted, so state and the eventual content are not yet determined. It uses the **same `release` type** as `WithholdResponse` (never, on signal, after a bound; one definition, not two). Distinct from `WithholdResponse`, which delays or prevents delivery after processing. Its resolution contract is section 3a. | `BEFORE_APPLY` |
| *proposed* `PatchResponse(patch)` | Replace fields of the genuine response by a **typed** patch, never a free-form byte edit (#59). | `BEFORE_SEND` |

**One notion of "response withheld", and one of "request held".** The model has exactly two: `WithholdResponse` (the response is withheld after processing) and `HoldRequest` (processing is held), sharing one `release` type. Today's `DisconnectConnection` at `AFTER_APPLY_BEFORE_RESPONSE` *is* `WithholdResponse(never, closeAfter = true)` (suppression, no content access); it keeps its capability id (`fault.after-apply-before-response.disconnect.api-0`) and its contract, and the new action's capability for the same cell is an alias, not a second mechanism. Hold and delay are the same action with a different `release`:

- **Delay is not its own action.** A timed delay is `WithholdResponse(after a bound)`. It is the one non-deterministic release (it depends on a clock), so its contract asserts bounds, never exact interleavings, and a scenario that needs a deterministic order uses a signalled release.
- **Hold stays a rule action armed ahead of traffic**, with a typed handle returned by `arm` (#58, #68). `WaitFor` stays observation-only (#13): it never holds anything.
- **Same-connection ordering.** kfake answers one connection's requests in order, so a withheld response blocks later requests on **that connection**. This is a backend property, stated in the capability's contract and surfaced to the consumer (a scenario that needs a request to overtake a withheld one drives it over another connection); it is a limit to report, not hide.
- **`closeAfter` at `AFTER_APPLY_BEFORE_RESPONSE`.** Only `closeAfter = true` is advertised there (today's behaviour). `WithholdResponse(never, closeAfter = false)` would hold the connection open forever and, on kfake, block it (same-connection ordering), so it is offered only at `BEFORE_SEND` and only where the backend can substantiate it.
- **Capability-id spelling (provisional).** `fault.<phase>.withhold.<api>[.never|.signal|.bound]` for `WithholdResponse` (the after-apply `disconnect` id stays as the alias above) and `fault.before-apply.hold.<api>[.signal|.bound]` for `HoldRequest`. The first implementing issue (#58, #125) fixes the final spelling together with its registered contract, as ADR-0004 requires.

### 3a. Request holds: the resolution contract

This section promotes the connection-loss decision of #125 (merged as a proposal in #145) into the decision. It binds only when this ADR is accepted.

A request held at `BEFORE_APPLY` has not been processed and has changed no broker state. A hold ends in **exactly one** terminal state:

| Terminal state | Meaning |
|---|---|
| `Released(cause)` | Processing resumed. Its effect is **not presumed**: *released for processing* is not *applied*. Cause: explicit release, or a `release = after a bound` that expired. |
| `Discarded(cause)` | The request was dropped **without ever being processed** and can never be released afterwards. Cause: the SUT's Kafka data-plane connection was definitively lost, or the session closed. |

Rules:

1. **Atomic resolution.** A hold's state moves from *held* to one terminal state by a single atomic compare-and-set inside the backend. That step is the **linearisation point**. Its racers are explicit release, connection loss, session close, bound expiry, and scenario cancellation or deadline (which end through the runner closing the session, so their cause is session close). Exactly one wins; the loser has no effect.
2. **Repeated release returns the established result.** A release after a release returns the same `Released`; after a discard it returns the same `Discarded` and processes nothing. Neither is an error. A release naming an unknown hold id is a typed not-found, never a hang.
3. **Never processed after discard.** The backend's wake-up of the held request must be answered "handled, do not apply". Whether a backend can guarantee this is a precondition for advertising the capability (fail closed), established by the contract and by #121 where it needs a backend hook.
4. **Release does not outrun loss.** If release wins, processing resumes. A connection loss afterwards affects only the response (an ordinary after-apply situation) and never undoes an effect.
5. **Only a definitive close discards.** A half-open or partitioned peer is not detected; such a hold ends by release, bound or session close. Losing a harness's **control** connection never discards or cancels a hold, and a session that closes with an unresolved hold discards it during cleanup.
6. **The record.** `RequestHoldResolved` (name to be settled with ADR-0006) carries the hold, request and connection identities, the terminal state and its cause. Event order: `RequestObserved`, `RuleMatched`, `FaultApplied` (mechanism *request scheduling*, recorded when the hold is established), then exactly one `RequestHoldResolved` caused by that `FaultApplied`. After `Released` the request's normal later events follow. After `Discarded` there is no `ResponseWritten` for it. The connection's `ConnectionClosed(PEER)` does not name the held request, so ADR-0006's rule that a `ConnectionClosed` naming a request names its causing `FaultApplied` is not engaged. The connection identity and close reason are carried as data on the resolution. A discard is the positive evidence that "never answered" rests on, and only a completed trace supports the claim.
7. **Response holds.** `WithholdResponse` resolves the same way: once, to *released* or *dropped*. Connection loss resolves the withheld **response** (dropped, or released to a closed connection) and never undoes the effect, because processing completed before the response existed.

**What the backend must guarantee before it advertises `HoldRequest`** (requirements on connection identity, #120). They are stated here because holds are the first fault whose correctness depends on them:

- **Identity.** A session-scoped, opaque connection id is minted by the transport wrapper when it accepts the connection, before any frame is read, never reused in the session, and carried on `RequestObserved`, `ResponseWritten` and `ConnectionClosed`. Absent stays absent.
- **Binding.** A request has a connection binding if and only if exactly one candidate held its byte-identical oldest frame; the binding is immutable and recorded. Otherwise it has none.
- **Fail closed.** A request without a binding is **never held**. `HoldRequest` is not advertised for ApiVersions or Metadata, whose binding is unknown by design (ADR-0013), so the rule is refused when armed instead of failing at run time. For every other API an unattributable request still fails the recorder closed, as today.
- **Loss signal.** For every connection the wrapper emits exactly one *closed* signal for any cause (peer, kfake, broker removal, shutdown), within a stated bound, whether or not kfake is reading the connection. A hold resolves on that signal only if the wrapper can prove it was observed before the request is processed (the compare-and-set above). If the wrapper cannot provide it, the capability is not advertised.
- **Frame lifecycle (hold resolution is not frame retirement).** The transport keeps each request's frame as the oldest unanswered frame of its connection and uses it to attribute the response (`ResponseWritten`; `adapter/cluster/transport.go`, `answered`). A held request's frame therefore stays outstanding while it is held. When the hold is **released**, the request is processed and answered normally, so its frame **stays** until the response is written or the connection ends; retiring it at release would break response attribution. When the hold is **discarded**, the request will never be answered, so its bookkeeping is retired safely at once (otherwise it would sit in front of later frames of that connection) and it is neither a candidate nor an orphan afterwards. A later byte-identical request (for example after the SUT restarts) is still ambiguous and still fails closed; that is a documented limit, never a guess. Removing fingerprint attribution altogether needs an upstream request-lifecycle id (#7, #121).

**Acceptance scenarios** (the BDD contract; the first slice is on Produce, whose effect has a log witness today, with OffsetCommit following once #62 provides the committed-offset witness):

1. Given a hold on Produce released twice, then the second release returns the established result and exactly one `RequestHoldResolved(Released)` exists.
2. Given a held Produce, when the SUT's data-plane connection closes, then exactly one `RequestHoldResolved(Discarded, connection lost)` exists, the record is absent from the log, and a later release returns the discard.
3. Given a race between release, connection loss, bound expiry and session close repeated many times, then every hold has exactly one resolution and it agrees with the log.
4. Losing a control connection discards nothing.
5. Closing the session discards an unresolved hold and records it.
6. A backend that cannot detect connection loss refuses the rule (`Unsupported`) and advertises nothing.
7. A hold on ApiVersions or Metadata is refused at arm time; a byte-identical request after a restart fails closed.
8. Given a released hold, the response that follows is attributed to its request (`ResponseWritten` names it); given a discarded hold, no later request on that connection is blocked or misattributed by the discarded frame.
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
| *proposed* `RequestHoldResolved` | How a held request ended: released for processing or discarded, with the cause (section 3a). Positive evidence that a discarded request was never processed. | That a released request took effect. |
| `ResponseWritten` | A complete frame was written (not received). | |
| `ConnectionClosed` | A connection closed, and why; names the faulted request when a fault closed it. | |
| **State witnesses** (#62) | The state **now**: log end offset, batch contents, producer state, each with its **provenance and ordering relative to events**. | The history that led to it. Unsupported witnesses **fail closed** (`CapabilityMissing`) and are never inferred from weaker observations. |

Events and witnesses are **different evidence with different semantics**. "The fault applied and the acknowledgment was lost" is shown by events. "The record is in the log exactly once" is shown by a witness. A scenario that needs both requires both capabilities; having one never stands in for the other. The spike read the log's end offset with a Kafka `ListOffsets(latest)` over the data plane, which is an offset observation whose meaning depends on the request and the isolation level; it is useful, but is **not** physical-log inspection and does not replace the witness.

**A fault is advertisable only together with the evidence that makes it attributable.** Every fault cell lists the observation capabilities it needs (always `observation.event.fault-applied`; for withholding also the response events; for after-apply also the applied evidence, once it exists). `HonestyCheck` is extended so a backend advertising a fault cell without those observation capabilities fails the build, as one advertising a capability without a contract does today.

### 7. Atomicity and request-triggered mutation

A rule executes atomically at one phase of one request inside the backend (ADR-0003, ADR-0005); the engine is never in the request path and no call leaves the process. A request-triggered mutation (#57) is therefore only possible where the backend can perform the mutation **within its request loop without calling out**; otherwise the cell is refused. Whether kfake can (for example moving a leader as the Nth Produce arrives, so that the request then sees the new leader) is **not assumed**: it is verified per capability by #57 and decided per capability by #121. A mutation that cannot be atomic with the request is not offered as a request-triggered one; the standalone mutation port (`cluster.mutation.*`) remains available.

### 8. Composition and conflicts

- **Observe-only rules never conflict**: any number may match one request; each yields its own `RuleMatched`.
- **At most one acting rule executes per request, regardless of phase** (today's behaviour: the session keeps a single pending fault per request). When several acting rules match one request, the **earliest armed** one is selected (this is the order ADR-0011 calls "first to match"; the two wordings are the same rule), whatever phases the rules declare: a rule at an earlier phase does **not** take precedence over a rule armed earlier for a later phase. All matching rules count the occurrence and record `RuleMatched`; only the selected rule may record `FaultApplied`, and its action executes at its declared phase. A matched rule that did not execute is visible, never silent (ADR-0006). Statically overlapping rules are **not** refused at arm time: the default is the order above. A stricter, opt-in mode that rejects provably conflicting rules may be added later without changing these semantics, and is not part of this decision.
- **Executing several actions at different phases of one request is composition**, and needs explicit semantics (an atomicity scope, ordering, evidence). It is deferred, with no design in this ADR.
- **A weaker simulation is never substituted.** The cell asked for is the cell honoured, or the rule is refused.
- **`ReturnError` on a request that has no response (`acks=0` Produce) is not executed as a disconnect.** An error cannot be delivered to such a request and an unsolicited frame would desynchronise the client, so the requested fault **cannot be executed**: it is never reported as applied (`FaultApplied` does not claim `ReturnError`), no Kafka response is written, and the scenario fails explicitly. Where the matching can exclude `acks=0` the combination is validated at arming; otherwise meeting such a request at execution time is a failure of the run, an `InfrastructureError` under ADR-0004 (a capability failure discovered after negotiation succeeded), never a silent change of action. Closing the connection for safe cleanup, if needed, is not recorded as the requested fault.
- **This intentionally changes an accepted contract and is not additive.** ADR-0011 (Fault execution) documented the former behaviour, executing and recording it as a disconnect. **Implemented under #56 (C1):** the sidecar no longer substitutes a disconnect; it fails the run (the recorder fails, so an observation ends in an explicit failure) and records no `FaultApplied`; the regression test was rewritten and ADR-0011 amended. No `acks` predicate exists, so the case is met at execution time, not arming.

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
| `BEFORE_SEND` `WithholdResponse` (hold on signal, delay, drop) | **Hold on signal implemented for Produce and OffsetCommit by retaining the response in the connection's writer (C2, #58); delay, drop and replace refused** | #58 (with #68 for the handle) |
| `BEFORE_APPLY` `HoldRequest` (hold on signal, delay), with the resolution contract of section 3a | **Implemented for Produce and OffsetCommit, release on signal only (C2, #125); a bound (delay) and every other API refused** | #125 (capability-gated; uses #68 for the handle, #56 for OffsetCommit extraction and group-id matching, #62 for the committed-offset witness); must not block unrelated request processing |
| `RequestHoldResolved` | **Recorded and advertised (C2, #125)** | #125 |
| `BEFORE_SEND` `PatchResponse` | Refused | #59 |
| `ApplyMutation` at `BEFORE_APPLY` / after apply | Refused | #57 |
| Broker-state-mutation faults (`mutation.<api>.<kind>`, e.g. `expire-producer-state`) | Refused | #63 |
| Matching predicates beyond API, topic, partition (group, member, transactional id, version, connection) | Refused | #56; connection: #60, needs #120 |
| Connection faults after delivery (close after response, half-open, truncation) | Refused | #60 |
| `ResponseWithheld`, `ResponseReleased` | **Recorded and advertised (C2, #58)** | #58 |
| processing completed, `OperationApplied`, state witnesses | Not recorded / not advertised | #62 |
| Bounded fault-fired / event wait | **Implemented** (#68): `FaultLifecycle.arm` returns a `FaultHandle` with hit counts, `waitMatched` and `waitFired` that replay from the arming cursor and end in a typed `FaultWait` | #68 |
| Hold release handle | **Offered: `FaultHandle.release()` and `waitResolved` (C2)** | #58, #125 (build on the handle) |

### 11. Worked examples

1. **After-apply Produce loss (the existing, spiked case).** Rule: Produce on `t/0`, `Occurrence(1, TOPIC_PARTITION)`, `AFTER_APPLY_BEFORE_RESPONSE`, `DisconnectConnection`. Capabilities: `fault.arming`, `fault.after-apply-before-response.disconnect.api-0`, `observation.event.fault-applied`, the response and close events. Events for the lost request: `RequestObserved`, `RuleMatched`, (proposed `OperationApplied`), `FaultApplied`, (proposed `ResponseWithheld`), `ConnectionClosed(FAULT)`, **no** `ResponseWritten`. The retry is a new request carrying the same producer id, epoch and base sequence. That the record is in the log once is a **witness**, not an event (spike: `ListOffsets` over the data plane, until #62 exists).
2. **Error 59, synthetic versus genuine.** *Synthetic:* `BEFORE_APPLY`, `ReturnError(59)` on Produce: capability `fault.before-apply.error.api-0.code-59`; the broker's producer state is intact, so the client sees 59 for a producer the broker still knows. *Genuine:* `ApplyMutation(expire-producer-state)` at `BEFORE_APPLY` of the Nth Produce (or as a standalone mutation before it): capability `fault.before-apply.mutation.api-0.expire-producer-state`; the broker's own logic answers 59 and a later `InitProducerId` yields a new identity; `ResponseWritten.error = 59` is caused by the request, not by a fabricating `FaultApplied`. A backend with only the first refuses the second.
3. **`OffsetCommit` failure.** `BEFORE_APPLY` `ReturnError(COORDINATOR_NOT_AVAILABLE)` on api-8 selected by group id (`fault.match.api-8.group-id`, `fault.before-apply.error.api-8.code-15`): the offset is **not** committed. The ambiguous variant, `AFTER_APPLY_BEFORE_RESPONSE` `ReturnError` on api-8, commits the offset and tells the client it failed (synthetic reply after a real application); a witness of the group's committed offset shows which happened. Both are refused until api-8 has a request extractor (ADR-0005 consequence) and the cells exist.
4. **Held or delayed response.** `BEFORE_SEND` `WithholdResponse(on signal)` on a Fetch: the genuine response is generated and its **content frozen**; a second connection's request overtakes it; the consumer releases the handle (or, for a delay, a bound expires); `ResponseWithheld` then `ResponseReleased`, then `ResponseWritten`. Holding the **request** at `BEFORE_APPLY` (`HoldRequest`) is a different operation: it defers processing, hence the state change and so the content: a different scenario with a different cell and action. Both stated limits apply (same-connection ordering; timed release asserts bounds only).
5. **Request-conditioned leader movement.** `ApplyMutation(move-leader)` at `BEFORE_APPLY` of the Nth Produce on `t/0`: the request then finds the new leader, and the **broker** answers `NOT_LEADER_OR_FOLLOWER`; broker-state mutation with broker error origin, so `FaultApplied` records the mutation and the error is organic. Needs atomic execution in the request loop (section 7): verified by #57, otherwise refused. The unconditional form is the existing `cluster.mutation.move-leader`.

## Changes it needs

None are made by this ADR.

**Domain** (`kestrel-domain`): the `WithholdResponse` and `PatchResponse` actions and their release and patch types; typed selector predicates; a mechanism (response injection, transport interference, request scheduling, broker-state mutation) and, for response injection only, an error origin (synthetic) on `FaultApplied`; a broker origin is inferred from the mutation and `ResponseWritten.error`; processing-completed and `OperationApplied` evidence (representation decided in #62); the `ResponseWithheld`, `ResponseReleased` and `RequestHoldResolved` events (the last also needs ADR-0006's per-request ordering note, because a held request may have no final event); capability id families `fault.match.*` and the response-phase cells in `FaultCapabilities`; a typed release handle and bounded wait on the arming result (#68). Each addition is additive. **Go backend:** `kestrel-backends/kfake/adapter/capability/capability.go` and `session.Required` hard-code the Java id scheme and need the new cells; new `ClusterMutation` kinds (for example `expire-producer-state`) belong to #63.

**Contracts and enforcement:** the `HonestyCheck` rule in section 6; contracts for each new cell, per ADR-0004; negative contracts (an unsupported API, version, predicate, phase or evidence is refused and never degraded); the control protocol (ADR-0010) carries the new actions and events, with absent staying absent for a non-JVM consumer (#54).

**Existing ADRs** (updated only on acceptance): ADR-0003 (phase guarantees), ADR-0004 (the extended id families), ADR-0005 (typed predicates on `RequestSelector`), ADR-0006 (the new records), ADR-0011 (the matrix replaces the sentence on refused faults), ADR-0013 (its "Not done" faults get owners). Each carries a note that it is refined by this ADR while it is Proposed.

### Changes to issues #56 to #63 and #68

| Issue | Change once this ADR is accepted |
|---|---|
| #56 | Owns **synthetic** error injection, the predicate extension and the `acks=0` change (refuse instead of substituting a disconnect: implementation, regression test, ADR-0011 amendment); labels itself synthetic; owns the after-apply error answer (the cell settled in section 10); gated on #63 for genuine `UNKNOWN_PRODUCER_ID` as before. |
| #57 | Adopts section 7: request-triggered mutation only where atomic in the loop, verified per capability; per-capability route decided in #121. |
| #58 | Becomes the **response-phase** issue: `WithholdResponse` (hold, delay, drop) with its events `ResponseWithheld` and `ResponseReleased` (emission, ordering, correlation, contracts, within ADR-0006's ordering and causality) and `BEFORE_SEND` error replacement, with the one-mechanism rule and the same-connection limit; depends on #68 for the release handle. `HoldRequest` (request scheduling) is **not** part of it: #125. |
| #59 | Remove the stale "#45 owns before-send faults"; owns only `PatchResponse` at `BEFORE_SEND`, typed patches, built on #58's phase. |
| #60 | Owns **connection** faults after delivery (not request phases) and connection selectors; needs #120 for the connection-scoped part. Its deliverable text on selective request or response drop and bounded delay moves to #58, which owns them. |
| #61 | None (done); its typed fields are the matching and evidence baseline. |
| #62 | Owns processing-completed evidence, `OperationApplied` semantics, `acks`, and the state witnesses with provenance; confirms events and witnesses are separate evidence. |
| #63 | Owns the **broker-state-mutation** (broker error origin) `UNKNOWN_PRODUCER_ID` and the mutation kinds behind it. |
| #68 | Owns the typed release handle and the bounded, race-safe fault-fired / event wait. Multi-fault composition beyond one acting rule per request stays deferred here, with no design in this ADR, so the issue's title and scope are trimmed to match (or split). |
| #125 | Owns `HoldRequest` and `RequestHoldResolved` under section 3a. Its dependencies are #68, #120, **#56** (OffsetCommit entity extraction and `fault.match.api-8.group-id`) and, for the "offset did not advance" claim, **#62**. Drop the stale "no work before acceptance" text. |

These are recorded here and as comments on the issues; their bodies change when the ADR is accepted, and follow-up issues are created then, not before.

## Open questions

Settled questions are recorded in the decision above and are not open: timed release is a `WithholdResponse` release kind (section 3); the acting-rule order is earliest armed, with a strict mode deferred (section 8); the capability-id spelling is provisional and fixed by the first implementing contract (section 3); the same-connection hold limit is a capability characteristic (sections 3 and 10); connection loss of a held request is section 3a.

1. **`OperationApplied` on kfake.** Response generation is not evidence of application (a broker can answer with an error without applying). Recommendation: record it only where there is an application hook or API-specific evidence strong enough (Produce has the log-backed contract); otherwise refuse the evidence and say so. Whether that needs an upstream hook is #121. This does not block acceptance: only the experimental after-apply cell depends on it today.
2. **Predicate set.** Which request fields beyond API, topic, partition and the listed identifiers are worth a typed predicate; each is added by a scenario that needs it, not speculatively. Workflow W20 needs `fault.match.api-8.group-id` with OffsetCommit entity extraction, which #56 owns.
3. **kfake routes (#121)** per cell: which refused cells are reachable by upstream contribution, a maintained fork, a wrapper (as ADR-0013) or a capability boundary. #121's table must include the request hold and its connection-loss detection, which it does not list today.
4. **Hold feasibility on kfake.** Whether a request can be held and later answered "do not apply" without blocking unrelated requests, and whether connection loss can be detected while kfake is not reading the connection (section 3a), is established by a spike under #125 and decided in #121. If it cannot, the capability is refused and workflow W20 is `Unsupported` on kfake.

## Consequences

- The fault issues share one vocabulary: one notion of a withheld response, one of a held request, and one `release` type for both.
- A consumer can tell a fabricated reply from a broker's own failure by capability id and by event, so an `UNKNOWN_PRODUCER_ID` test cannot pass on the synthetic stand-in.
- "Applied" has a stated meaning at each strength, and events never stand in for state.
- The set of capability ids grows with each cell, by design (ADR-0004); contracts grow with it.
- Some cells may stay capability boundaries for kfake (section 7, #121). That is a valid outcome, reported and not hidden.

## Implementation notes (C2, #125, #58)

What the implementation settled where this ADR left room, and what it found:

- **Release names the rule, not a hold id.** A hold is identified by the rule that made it and the request it held (the hold id is an opaque `hold-N` that appears in the events and in the outcome). `release(rule)` resolves every hold the rule still holds and returns the **established outcome of every hold the rule made**, in order, so a repeated release returns the same list and a release after a discard returns the discard (section 3a rule 2). A rule that has held nothing yet, or a rule that does not exist, is `NotFound`; wait for the `FaultApplied` (or `waitResolved`) first. The wait for a resolution is a read of the trace like every wait (`FaultHandle.waitResolved`).
- **Only release on signal.** The `release` type of section 3 is offered as *signal* only; a bound has no id and is refused, so a half-open peer's hold ends by release or by the session (section 3a rule 5; the spike showed the half-open peer is not detected).
- **The hold exists before it is announced, and the resolution follows the announcement.** The hold is begun, then `FaultApplied` is recorded, then the hold is established; a resolution is recorded only after that, so a release that races the announcement cannot record `RequestHoldResolved` before its own `FaultApplied`, and a hold lost the moment it begins is still recorded after it. The resolution is recorded before the held request is processed or the withheld response is written, and a loser of the race returns only once it exists.
- **Event order and causes.** `RequestObserved`, `RuleMatched`, `FaultApplied(hold-request, BEFORE_APPLY)`, one `RequestHoldResolved` caused by that `FaultApplied` (carrying the hold, rule, request and connection), then, after a release, the request's `ResponseWritten` (caused by its `RequestObserved`, on the same connection). For a response hold: `FaultApplied(withhold-response, BEFORE_SEND)`, `ResponseWithheld` (caused by it), `ResponseReleased` (caused by the withholding; `DISCARDED` is a drop), then `ResponseWritten` only for a release. `EventTrace` refuses a double resolution, a response after a discard and a resolution of another rule, request or connection, and a discard (or a dropped response) is positive evidence for `RequestView.neverAnswered()` even in a live prefix.
- **Frame lifecycle, as implemented.** A request hold's frame stays the connection's oldest unclaimed-or-unanswered frame while held; a released request is answered normally and the frame leaves with its response; a discard retires the frame at once (kfake closes the connection of a discarded request, as it does for any control that answers with an error). A **withheld response** has already left the queue when its write begins (the frame is popped to attribute the response) and is held by the writer's closure; later frames of the connection are attributed normally.
- **Pipelined requests behind a held one.** With `SleepOutOfOrder`, which production sets, kfake hands the next request of a connection to its loop while an earlier one sleeps. The transport therefore attributes a request to the oldest frame **no earlier request has claimed** (not simply the oldest), skipping a frame tolerated as ambiguous; before this change a Java producer with several requests in flight on a held connection would have failed the recorder. The request behind a held one is **applied while the first waits** (not held: the rule fires once), a characteristic of the capability (a hold reorders across and within a connection).
- **A request whose connection closed before it was handled is held as lost.** kfake applies such a request unless something stops it; the hold is discarded at once and the request is never processed (`TestARequestWhoseConnectionWasResetBeforeItWasHandledIsNeverApplied`, repeated under the race detector). The transport keeps the frame of a bound request whose connection closes (capped, consumed by the hold that asks) so a hold never finds its request nowhere; this was a real race found by repeating the test.
- **Fail closed.** A request without a binding to exactly one **observed** connection is never held: the recorder fails and the request is not applied (`HoldTarget` refuses it). ApiVersions and Metadata are refused when armed (the ids are not advertised). A matched `HoldRequest` on an `acks=0` Produce is held like any request (it has a connection); a `WithholdResponse` on one is never applied (there is no response), so the runner sees a match without a `FaultApplied`.
- **Losing a control connection.** Losing a connection that did not start the session discards nothing; losing the one that did ends the session, which discards the hold with cause `SESSION_CLOSED` (never `CONNECTION_LOST`).
- **The runner.** A hold nobody releases ends the run as `Failed(DEADLINE_EXCEEDED)` (the workload waits for a response that never comes) and the close that completes the trace discards and records it; `disarm` never releases or discards a hold already made. A hold with no recorded resolution on a complete trace is an `InfrastructureError`. A `ReleaseHold` step waits for the hold to be established and releases it.

- **Each arming of a rule id is a generation; a release reaches only the latest one.** A rule id can be disarmed and armed again (the B5 lifecycle), so a hold belongs to the arming that made it (the sidecar's registry keys it by rule and generation, the generation being fixed when the rule matches, not when the hold is begun). A release resolves and reports only the holds of the rule's latest arming, and a rule whose latest arming has held nothing is `NotFound` whatever an earlier arming held. A hold of an earlier arming is never released through a later one: it stays held until its own connection is lost or the session closes, and the close still discards and records it. Rule 2 of section 3a is therefore per arming. Over the wire a release names only the rule id, so the backend cannot tell an old handle from a new one; the Java handle closes that gap: a `FaultHandle` is the lifetime of one arming and, once disarmed through it, `release()` throws `IllegalStateException` and asks the backend for nothing (fail closed, never a release by accident), while a raw `release(rule)` through the port resolves the latest arming, disarmed or not. Two races are closed in `SessionFaultLifecycle`: a handle attributes a `RequestHoldResolved` or `ResponseWithheld` to its arming only when it is caused by a `FaultApplied` the handle saw (the rule id alone cannot tell generations apart, so an event with an unknown or foreign cause never satisfies `waitResolved`, fail closed), and `release()` and `disarm()` of one handle are serialised by a per-handle operation gate (a disarm waits for a release in flight, so the id cannot be armed again while the old handle's release is inside the backend; the gate is not the lock event delivery takes). Events now carry the generation: a backend that advertises `observation.field.rule.arming` stamps the generation of the arming on `RuleArmed`, `RuleMatched`, `FaultApplied`, `RequestHoldResolved` and `ResponseWithheld` (an optional `arming` on the domain events and on `control.proto`, additive within the version; the sidecar stamps it from the generation it already captures when a rule matches, so a late event of an earlier arming keeps its own number), and a handle attributes hits, applied counts, resolutions and withholdings by (rule id, generation), never by the rule id alone, learning its generation from its own `RuleArmed`. A backend that stamps nothing stays supported through a fail-closed fallback: its events are attributed by rule id only while the arming is the first of its id through that lifecycle (no earlier arming can then have an event to confuse), and otherwise they are never counted and never satisfy a wait. This closes the earlier limit that counts attributed by rule id (`RuleArmingContract`, `RuleArmingContractBitesTest`, `HoldLifecycleTest`: a first arming's FaultApplied recorded after the second arming began). Tests (`TestAReleaseAfterAReArmResolvesOnlyTheHoldsOfTheNewArming`, `HoldContract.aReleaseThroughANewArmingNeverReleasesAnEarlierArmingsHold` with the flaw `RELEASE_CROSSES_ARMINGS`, `HoldLifecycleTest`).

## Decisions for review (C2, #125, #58)

Choices made by the implementation that a reviewer may want to change; each is reversible without touching an accepted contract.

1. **Release names a rule and returns every hold's established outcome** (above), instead of taking a hold id. The hold id is in the events and the outcome, so a later `release(holdId)` can be added without changing either.
2. **Release on signal only.** A bound (`release = after a bound`) is not advertised: it is the only way a half-open hold could end, and its contract asserts bounds, not interleavings (section 3). Add it with its own contract when a scenario needs it.
3. **`WithholdResponse` is offered at `BEFORE_SEND` only,** as section 3 says; the existing after-apply drop keeps its disconnect capability and contract. The response-hold cell is **experimental on the same terms as the after-apply cell** (it rests on the three undocumented kfake properties of ADR-0013 and has no second client yet).
4. **`RequestHoldResolved` requires its connection** (a `ConnectionId`, not an `Optional`): a hold exists only for a bound request, so an event that cannot name one is not a resolution. It fails the domain constructor and is a protocol violation on the wire.
5. **Holds are advertised for Produce and OffsetCommit only** (`capability.HoldAPIs`): the two APIs a witness shows the effect of. A Fetch hold interacts with kfake's long-poll waiting and has no witness; ApiVersions and Metadata are never held.
6. **`ReleaseHold` is a scenario step,** so a scenario can release a hold at a stated point (it waits for the hold to be established). A scenario with no step to release one ends at its deadline; the alternative (release at the end of the workload) would hide a client that never recovers.
7. **A hold is not undone by `disarm`.** Removing the rule leaves held requests as they are (as the port already says of matched requests), and they end with the session.
8. **The discarded request's connection is closed by kfake.** An error from the woken control closes the connection; a client of a discarded request therefore sees its connection end, which is also what a real broker that dropped the request would show. There is no way, through the control API, to discard and keep the connection.
9. **Holds belong to the arming that made them** (above): a release after a re-arm never reaches an earlier arming's holds, which stay held until their connection is lost or the session closes; a disarmed Java handle refuses to release. The alternative (releasing every hold ever made under the id) crosses the lifetimes of two armings and was rejected as a release by accident.
10. **The effect of a request is read through the sidecar's state witnesses,** not through a Kafka read, because a read through the engine would be counted, observed and open to the faults of the run (ADR-0006 section 7).
