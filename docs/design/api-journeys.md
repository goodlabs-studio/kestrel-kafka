# KESTREL API: three consumer journeys (A9, step 3)

**Status:** working draft for review (#54). Design only. These journeys test the resource model (`api-resource-model.md`) by writing, for three representative journeys, **illustrative Java consumer code** and the **corresponding remote exchanges**.

> **Superseded in part.** The remote-operation sketches in this document (operation ids with per-principal sequences, streams, epochs, a low-water mark, `retry-unsafe` and the reconcile read of a stream) are **design history**. The remote retry-safety contract is now a **client-supplied idempotency key plus `Operation.Get`**, with admission, conflict locks and settlement on the server: see `docs/design/remote-control-foundation.md` and the proposed ADR-0017. ADR-0017 is **Proposed**: its current proposal supersedes these illustrative sketches **for design purposes**, without becoming an accepted contract. The semantics (resources, evidence, lifetimes) of the resource model are unchanged.

**Read this before the code.**
- Nothing here is a proposed signature or endpoint. Identifiers, field names and message shapes are **illustrative**, chosen only to make the shape of the consumer experience visible. Where an existing public type is used it is marked `existing`; everything else is `new (illustrative)`.
- The aim is to find out whether the resource model yields a **coherent consumer experience** and which **common primitives** recur, not to fix an API. Neither surface is derived mechanically from the other.
- ADR-0015 is a provisional baseline, pending acceptance. Several capabilities used below (holds, witnesses, richer faults) are not implemented by any backend today.

## Journey 1: stateful fault execution (Java first, then remote)

Intent: *open a cluster, arm a fault that holds a response, wait until it is held, capture a witness, release the hold, complete, and inspect the evidence.* Exercises W1, W2/W3 (shape), W4, W5, W6, W16/W19 (evidence), R1-R3, R7, R17.

### 1a. Java sketch

```java
// existing: lifecycle and negotiation
try (BackendRegistry registry = BackendRegistry.discover()) {                       // existing
    ClusterOpening opening = KestrelBootstrap
        .openCluster(registry, "kfake", Map.of())                                  // existing
        .open(ClusterRequest.of(spec).requiring(HOLD_RESPONSE, STATE_WITNESS));    // existing + new capability ids (illustrative)
    if (!(opening instanceof ClusterOpening.Opened opened)) { /* typed refusal: Unsupported / Inapplicable / ... */ return; }

    try (ClusterHandle cluster = opened.handle()) {                                // existing
        // arm: returns the installation, which now also gives hold access
        RuleInstallation rule = cluster.faults().arm(                              // existing port, richer result (new)
            new FaultRule(new RuleId("hold-1"),                                    // existing
                RequestSelector.of(OFFSET_COMMIT, topic, partition, new Occurrence(3, TOPIC_PARTITION)),
                RequestPhase.BEFORE_SEND,                                          // existing phase, not advertised by kfake today
                new RuleAction.WithholdResponse(Release.onSignal())));             // new (ADR-0015)

        // synchronise by position, not by polling; typed result either way
        Awaited held = cluster.events()                                            // new (illustrative)
            .from(rule.position())                                                 // from the arming position: also succeeds if it already happened
            .await(Match.holdOf(rule.id()), Duration.ofSeconds(10));
        Hold hold = switch (held) {                                                // sealed result (Java 17: use instanceof in practice)
            case Awaited.Matched m   -> m.hold();
            case Awaited.TimedOut t  -> throw new AssertionError("not held by " + t.lastPosition());
            case Awaited.Lost l      -> throw new AssertionError("evidence lost: " + l);   // never reported as "did not happen"
        };

        // capture a witness while the session is open; it states what it can guarantee
        Witness w = cluster.state().witness(                                        // new; the handle gains state()
            Witness.logEndOffset(topic, partition),
            Consistency.atLeast(AFTER_FRONTIER));                                   // refused (CapabilityMissing) if the backend cannot substantiate it

        cluster.holds().release(hold.id());                                         // new; idempotent: a repeat returns the established result
        cluster.events().from(rule.position()).await(Match.released(hold.id()), Duration.ofSeconds(10));

        EventTrace trace = cluster.finishTrace();                                   // new: subscribe-collect-close-drain (ADR-0014 deferred finish())
        trace.requests(...); w.provenance(); w.frontier(); // claims name which kind of evidence supports them
    }
}
```

### 1b. Remote exchanges for the same journey (illustrative)

Conventions: JSON for readability; every mutating command carries a client-assigned `operationId`; events are streamed with a `position`.

```text
→ POST /sessions                      {sessionId:"s-7f", operationId:"op-1", spec:{...}, requires:["fault.hold-response", "state.witness"]}
← 201                                 {sessionId:"s-7f", bootstrap:{containerNet:"192.168.65.254:9092", host:"127.0.0.1:9092"},
                                       capabilities:[...], attachment:{id:"a-1", credential:"<secret>", rights:"owner"}}
   (refusal) 422 {error:"unsupported", stage:"preflight", missing:["state.witness"]}      # nothing provisioned

→ PUT /sessions/s-7f/rules/hold-1     {operationId:"op-2", selector:{api:8, topic:"t", partition:0, nth:3, scope:"topic-partition"},
                                       phase:"before-send", action:{withhold:{release:"on-signal"}}}
← 201                                 {ruleId:"hold-1", position:41, status:{state:"armed", source:"authoritative"}}
   (same PUT again, same body)        → 200 same result            # natural idempotency by rule id + content fingerprint
   (same id, different body)          → 409 {error:"conflict"}

→ GET  /sessions/s-7f/events?from=41&until=hold-held(hold-1)&timeout=10s      # server-sent, resumable by position
← event {position:57, type:"hold.created", holdId:"h-9", ruleId:"hold-1", requestId:"req-12"|null, attribution:"known"}
   (or) {result:"timed-out", lastPosition:60}   (or) {error:"observation-lost", requested:41, oldestRetained:3000}

→ POST /sessions/s-7f/witnesses       {operationId:"op-3", kind:"log-end-offset", topic:"t", partition:0, require:{consistency:"after-frontier"}}
← 200 {witnessId:"w-1", value:{...}, provenance:{mechanism:"..."}, frontier:57, consistency:"after-frontier"}
   (or) 422 {error:"unsupported", missing:["state.witness.log-end-offset.after-frontier"]}

→ POST /sessions/s-7f/holds/h-9/release {operationId:"op-4"}
← 200 {holdId:"h-9", state:"released"}    (repeat → 200 same; racing cancel → 200 with the established state)
```

### 1c. What Journey 1 shows

- **Recurring primitive 1: await by position.** "From this position, until this match, within this bound, with a typed result" appears three times. It is one primitive, not three special-purpose waits.
- **Recurring primitive 2: sealed typed results** (`Matched` / `TimedOut` / `Lost`; `Witness` or refusal; `Opened` / `Unsupported`) that survive the projection unchanged.
- **Natural idempotency by identity + content fingerprint** (rule id, hold id) removes the need for operation ids on some commands, but arming carries one anyway for uniformity (open question, below).
- **The handle gains four things**: events (await, subscribe), state (witnesses), holds, and a trace finisher. All are additive to `ClusterHandle` (ADR-0014).
- **Evidence is labelled**: a witness carries provenance, frontier and a consistency guarantee; a rule status carries its source.
- **Open question J1.** Does `await` take a general `Match` predicate (an `EventTrace`-style filter) or a closed set of named waits? A general predicate must be expressible remotely; a closed set may be too narrow for W16/W19.

## Journey 2: remote ownership and recovery (remote first, then the Java contrast)

Intent: *create a session, attach clients with different rights, run a mutation whose acknowledgment is lost, reconcile it, and close the session, whose close acknowledgment is also lost.* Exercises W10, W11, W17, R9, R10, R14, R16.

### 2a. Remote exchanges (illustrative)

```text
→ POST /sessions                        {sessionId:"s-7f", operationId:"op-1", spec:{brokers:3, ...}}
← 201  {..., attachment:{id:"a-1", credential:"<owner secret>", rights:"owner"}}
   # recovery authority is established HERE, at creation, independent of any later close acknowledgment: either the response carries a
   # read-only recovery capability, or the request carried a client-chosen recovery verifier so nothing needs to survive a lost response

→ POST /sessions/s-7f/attachments       (credential: a-1)  {operationId:"op-2", rights:"observer", expires:"2h"}
← 201  {attachment:{id:"a-2", credential:"<observer secret>", rights:"observer", expires:"..."}}

→ GET  /sessions/s-7f/events?from=1     (credential: a-2)   → streamed, allowed
→ PUT  /sessions/s-7f/rules/r-1 {...}   (credential: a-2)   → 403 {error:"forbidden", needs:"operator"}
→ PUT  /sessions/s-7f/rules/r-1 {...}   (no credential, caller merely knows "s-7f")  → 401/403, never acts   # possession of an id confers no authority

→ POST /sessions/s-7f/mutations         (credential: a-1)  {operationId:"op-5", mutation:{addBroker:{}}}
   … server applies it; the acknowledgment is lost; the client reconnects …
→ GET  /sessions/s-7f/operations/op-5   (credential: a-1)
← 200  {operationId:"op-5", state:"applied", result:{brokerId:3}, intent:"<fingerprint>"}
→ POST /sessions/s-7f/mutations         {operationId:"op-5", mutation:{addBroker:{}}}      # retry, same intent
← 200  {... same result ...}                                                                  # no second broker
→ POST /sessions/s-7f/mutations         {operationId:"op-5", mutation:{removeBroker:{id:1}}}  # same id, different intent
← 409  {error:"operation-id-reused"}

→ DELETE /sessions/s-7f                 (credential: a-1)  {operationId:"op-9"}
   … applied; acknowledgment lost; the session and its live records are gone …
→ GET  /terminal/sessions/s-7f/operations/op-9   (recovery authority from creation; the owner attachment a-1 was revoked by the close)
← 200  {operationId:"op-9", state:"applied", target:"session-closed", terminalRecord:{expires:"..."}}   # bounded terminal record, read-only
   (after expiry)                       ← 404 {error:"session-unknown-or-ended"}                       # a different typed result, never silence
   (record evicted by a quota while the session lives) ← 200 {state:"unknown"}                        # never a guess
```

### 2b. Java contrast

```java
// In process there is no lost acknowledgment, no second client and no credential:
cluster.mutations().execute(ClusterMutation.AddBroker.next());   // existing; returns void today
```
The in-process surface has none of this ambiguity, which is why these concerns belong to the remote projection rather than to the semantic model. The **one Java-side change** this journey asks for is that mutations return their **effect** (the assigned broker id), which is useful in both projections (W17).

### 2c. What Journey 2 shows

- **Operation records** are queried by id and carry the intent fingerprint; they have no create/delete lifecycle of their own.
- **Post-close reconciliation** needs a terminal record with an explicit expiry: without it, `op-9` could not be resolved.
- **Attachments** are the unit of authority: rights (`owner`, `operator`, `observer`), expiry and revocation. A session id alone authorises nothing.
- **Open question J2.** Rights granularity: three levels, or per-operation grants? And who may mint attachments (owner only?).
- **Open question J3.** Is the terminal record keyed by session id (host-scoped) or by the owner's attachment? W10 argues for session id with the right to read it held by the attachment that issued the close.

## Journey 3: declarative scenario with an external workload (remote first, then Java)

Intent: *select a scenario variant, coordinate an external workload, synchronise on events, evaluate premises and assertions, and recover the terminal outcome after a disconnection.* Exercises W7, W13-W15, W8, R15, R18.

### 3a. Remote exchanges (illustrative)

```text
→ POST /executions                       {executionId:"x-3", operationId:"op-1",
                                          scenario:{name:"lost-ack-recovery", variants:[...], steps:[...], assertions:[{trace:"..."}, {workload:"recovered"}],
                                                    premises:[...], deadline:"60s"},
                                          compatibility:{target:{release:"3.7"}, clientProfile:{...}}}
← 202  {executionId:"x-3", state:"preflight"}

→ GET  /executions/x-3/events            # streamed: host-to-client coordination plus progress
← {type:"preflight.done", selection:{variant:"v-classic", verdicts:[...], provenance:"..."}, requires:[...]}   # variant chosen once, unambiguously
   (refusals, before anything is provisioned:)
   {state:"terminal", outcome:{kind:"inapplicable", evidence:[...]}}    |  {kind:"unsupported", stage:"preflight", missing:[...]}
← {type:"workload.start", endpoints:{containerNet:"...", host:"..."}, armedThrough:41}   # host: rules armed; goes to the harness, which starts its own workload or SUT
   … the client runs its own workload against the bootstrap endpoint …
→ POST /executions/x-3/workload/ready     (optional, earlier) / /finished {observations:{...typed...}}
← {type:"progress", position:57, ...}
← {type:"draining"}  →  {state:"terminal", outcome:{kind:"passed", results:[...]}, selection:{...}, premises:[...]}

   (the client loses its connection mid-run)
→ GET  /executions/x-3                    # by stable identity, on reconnect
← 200 {state:"running"}  |  {state:"terminal", outcome:{...}}  |  404 {error:"execution-unknown", reason:"host-restarted"}
   # if the client cannot reach the host at all, the client's own result is "indeterminate", never a fabricated outcome and never passed
```

### 3b. Java contrast

```java
ExecuteScenario run = KestrelBootstrap.executeScenarioOn(registry, "kfake", Map.of(), workload);   // existing
ScenarioResult result = run.run(scenario);                                                        // existing: always returns; failures are outcomes
```
The Java engine runs the `WorkloadDriver` (a caller-supplied adapter) on its own thread; the remote consumer **coordinates** its workload through two signals (`workload.start`, `workload.finished`). Both signals are exchanged with the **harness**, which independently manages the system under test: KESTREL does not directly manage the SUT (in scenario-runner mode a caller-supplied `WorkloadDriver` may coordinate its lifecycle), and a harness that orchestrates the SUT entirely itself needs neither (the externally orchestrated model of ADR-0014; see W20). The **observable semantics** (variant selection, premises, trace, deadline, outcome precedence) are the same; the **mechanism** differs, as intended.

### 3c. What Journey 3 shows

- **Execution is a resource with an identity** the client can query after disconnection; its status answer is `running`, `terminal(outcome)`, `unknown(reason)`, and, on the client side only, `indeterminate`.
- **The host sends coordination events on the same stream as progress.** The workload protocol is two client calls and one host signal; the host never runs foreign code.
- **Variant selection and premise evidence are part of the result**, equal on both surfaces (R18).
- **Open question J4.** Assertions evaluated by the consumer (for example "the client recovered"): do they feed the typed outcome via the `workload.finished` report (typed observations) with the host evaluating a declarative assertion over them, or does the consumer return a verdict? The first keeps outcome semantics on the host and is the hypothesis; it needs a portable observation format (#69).
- **Open question J5.** What the host does if the workload never reports (deadline, cancellation, loss of the coordinator): the outcome must be `Failed(DEADLINE_EXCEEDED)` or `Cancelled` under the accepted precedence, plus a report of an uncooperative workload.

## Cross-journey findings

### Common primitives (no special-purpose operation per workflow)

| Primitive | Used by | Notes |
|---|---|---|
| **Await by position**: from a position, until a match, within a bound; typed result | J1, J3 | one primitive for events, holds, rule application, execution progress |
| **Sealed typed results** preserved across projections | J1, J2, J3 | `Opened/Unsupported/...`, `Matched/TimedOut/Lost`, outcome, witness-or-refusal |
| **Identity plus content fingerprint** | J1, J2, J3 | rules, holds, operations, executions: same id and content = same resource; same id and different content = conflict |
| **Operation record, queryable** | J2, J3 | no lifecycle of its own; bounded; terminal record for session close |
| **Attachment with rights** | J2 | authority comes from it, never from knowing an id |
| **Labelled evidence** | J1, J3 | source of a status; provenance, frontier and consistency of a witness |
| **Effect-returning mutations** | J2 | additive on the Java SPI; needed by both projections |

### New questions raised by the journeys

| ID | Question |
|---|---|
| J1 | General match predicate for `await`, or a closed set of waits? |
| J2 | Rights granularity and who may mint attachments |
| J3 | Keying and visibility of the terminal session record |
| J4 | How consumer-evaluated assertions reach the outcome (host-evaluated declarative assertions over reported observations is the hypothesis) |
| J5 | Host behaviour when the external workload never reports |
| J6 | Is `operationId` mandatory on every mutating command, or only where there is no natural identity? Uniformity argues for mandatory; naturally idempotent commands argue for optional |

### Preliminary expressibility (to be verified formally in step 4)

| Workflow | Expressed by | Special-purpose operation needed? |
|---|---|---|
| W1, W4, W5 | await, subscribe, witness, typed results | no |
| W2, W3 | holds, await, topology/mutation effects, witness consistency | topology **query** (R6) is not yet covered by any journey |
| W6, W19 | labelled evidence, attribution on events | trace scope and attribution fields; no new operation |
| W7, W15 | execution preflight result with selection | no |
| W8 | cancel on execution; cleanup records; process death via execution status | the cancel operation on an execution (not shown) |
| W9 | session per execution, plus a statement of isolation scope | the isolation request/guarantee (R11) not yet shown |
| W10, W11 | attachments, operation records, terminal record | no |
| W12 | endpoints per vantage point in the open result | no |
| W13 | version negotiation at connect | not shown; a connect/handshake exchange is still to be drawn |
| W14 | executions, workload coordination, recovery by id | no |
| W16, W17, W18 | rule evidence and mutation effects | topology query again; mechanism/origin fields on events |

Gaps these journeys do **not** yet exercise: topology queries (R6), isolation guarantees (R11), the connect/version handshake (W13), execution cancellation (W8) and attachment revocation. Step 4 either covers them with the same primitives or records them as additions.

## What this checkpoint asks of reviewers

1. Do the three journeys read as a coherent consumer experience on both surfaces, or does a projection feel mechanically derived from the other?
2. Are the seven common primitives the right base vocabulary? Is anything missing or redundant?
3. Direction on J1-J6 (resolve now, or carry into step 4).
4. Whether to add journeys for the unexercised gaps (topology queries, isolation, handshake, cancellation, revocation) before step 4, or to cover them in step 4's workflow-by-workflow check.

No signatures or endpoints are settled. Step 4 then validates W1-W19 against both projections, produces the gap analysis against existing types (with compatibility consequences), the ADR changes and a staged implementation plan.
