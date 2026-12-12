# ADR-0014: The cluster handle, for tests that orchestrate their own system under test

**Status:** Accepted (#97), after review. It builds on ADR-0001 (dependency rule), ADR-0003 (the ports), ADR-0004 (capabilities and the no-silent-pass rule), ADR-0006 (observation), ADR-0007 (compatibility), ADR-0008 (consumer API, distribution and the launcher) and ADR-0010 (the control protocol), and resolves ADR-0008's open question on orphan prevention. It adds no scenario semantics. **Amended at the G2 review of 2026-11-19 (#54, #132):** the former proposed amendment (one canonical await, a trace finisher, the concurrency contract, `Closed` semantics, and a refinement of "adds no semantics") is accepted and is the final section; the sentences it supersedes are marked where they stand.

The #316 alpha.3 review (2026-12-01) accepts the owned-process death, cached-port and failed-release ownership clarification below.

**Implementation:** Verified. `OpenCluster`, `ClusterRequest`, the sealed `ClusterOpening`, `ClusterHandle` and `KestrelBootstrap.openCluster` negotiate exactly as scenario execution does, through the shared `ClusterGate` (which adds `ClusterSpecification.derivedRequirements()` itself). `BackendRegistry` owns the lifecycle: it is closeable, owns every session started through its backends and every resource a provider hands to its `ResourceScope`, and its shutdown is proven against a controllable backend (`RegistryOwnershipTest`). The kfake `BackendProvider` launches the sidecar on first use, from an explicit executable or the packaged one extracted to an owner-only cache and verified against the embedded SHA-256 immediately before it runs; it shares one process per registry among backends with the same process-affecting settings, bounds its shutdown, refuses a control plane beyond loopback, and the sidecar exits when its standard input ends (`--exit-on-stdin-eof`, bounded by `--shutdown-grace`), proven by killing the owning JVM (`ManagedProcessTest`, `KfakeLauncherTest`). `kestrel-consumer-acceptance` resolves KESTREL only from the staged artifacts with no Go on its PATH, opens a cluster, runs an unmodified Kafka producer and consumer in another process, changes the cluster under it and reads the log independently (`:kestrel-dist:acceptConsumer`, part of `verifyDistribution`). `ClusterHandle.faults()` (#68, ADR-0015; the tracked lifecycle, #525 S8) gives the handle a per-rule observation subscription, a ledger of the rules armed through the lifecycle and a `disarmAll` that `close()` runs before releasing the session; there is no `ResetCluster`: a session close is final and a new session is the reset. Since #525 S8 the lifecycle is `ClusterHandle.faults()` itself (the raw port is `spi().rawFaults()`; `faultLifecycle()` is gone), it also arms connection rules (`ConnectionRuleHandle`), returns hold handles (`awaitHeld`, `HoldHandle`) and disarms by `Scope` (`REQUEST_RULES`, `CONNECTION_RULES`, `ALL`), proven by `TrackedFaultFamiliesTest`, `ClusterOpeningServiceTest` and the consumer workflow W10. `state()` composes the session's `StateInspectionPort` (ADR-0017 B4b). The G2 amendment is implemented (B1 stage 1, #54): `events().await(...)` (P1, without `now()`), `finish()` (P2), the `Closed` rules (P4) and the refusal after an unresolved mutation (P7, #160) are tested by `ClusterHandleAwaitFinishTest` and `ClusterHandleUnresolvedGuardTest`; open: typed `EventMatch` field values, defining `FaultHandle.waitFired` through `await`, and a test that a subscriber callback may call `close()`. Names and signatures stay illustrative; see "Implementation notes (B1 stage 1)". Where the amendment supersedes a sentence above, that sentence is marked "Superseded in part by the amendment". The regression test that a non-loopback data-plane bind leaves the control plane on loopback (#55) is not a launcher gate; the launcher refuses a non-loopback control plane regardless.

## Context

ADR-0008 describes three ways to consume KESTREL, and all three **run a scenario**: the framework provisions a session, executes steps against it and returns a `ScenarioResult`. That fits a workload KESTREL can start for itself. It does not fit a system under test that someone else runs: a Kafka proxy, a Kafka Streams or Flink job, an application with its own process, lifecycle and assertions. That test needs the opposite arrangement. It needs **a running cluster to point at**, the ability to change it (add or remove a broker, arm a fault) and to look at it (observations) while its own test runs, and it decides for itself what passed.

When this ADR was written the only public entry point was `KestrelBootstrap.executeScenarioOn`, which owns the whole execution, and nothing outside the test sources launched the sidecar. `openCluster` and the provider's launcher below are the decision; both now exist.

## Decision

### A. A cluster handle is a second driving adapter's base, next to scenario execution

```text
executeScenarioOn ──► ExecuteScenario ──┐
                                        ├──► CompatibilityGate + preflight ──► ClusterBackend ──► ClusterSession
openCluster ───────► OpenCluster ───────┘
```

A new inbound port, `OpenCluster`, opens a cluster and returns a **`ClusterHandle`**. The handle is what the issue calls a session; it is not named so, because `ClusterSession` is already the backend's outbound port. Both entry points go through the **same gate**: the compatibility negotiation of ADR-0007, the capability preflight before anything is provisioned, and the runtime check after start. They share the code, not a copy of it, so the two can never disagree about what a backend supports. The gate's input is today a `Scenario`; it becomes a small domain value that says what a user of a cluster needs (the cluster specification, the declared capabilities, the compatibility requirements and the client profile), which a `Scenario` supplies for itself and an opener supplies directly. Scenarios, steps, the runner and `executeScenarioOn` are unchanged and stay.

**What is required is derived, not only declared.** `Scenario.requiredCapabilities()` is more than the declared set: it adds what the cluster specification itself asks for (a non-default `BrokerEndpoints` needs `cluster.endpoints`, topic configurations need `cluster.topic.config`, enabled auto-creation needs `cluster.topic.auto-create`), and what steps, assertions and premises ask for. An opener that checked only the capabilities it declared would accept a cluster that an equivalent scenario is refused before provisioning. So the **specification-derived requirements are one piece of shared logic** (in the domain, next to `ClusterSpecification`), and both paths take the union of them and of what the caller declared. Step-, assertion- and premise-derived requirements stay with the scenario and its runner: an opener has none. The shared gate also keeps the **order of ADR-0007**: variants are selected first and capabilities are derived from the variant that was selected, never from the unresolved scenario (`requiredCapabilities()` rejects one for that reason). Both invariants are pinned before the refactor and checked after it (see Consequences).

The handle **adds no scenario semantics**: it runs no steps, evaluates no assertions and classifies no outcome. It exposes the ports a session already has, and the rule that holds for them holds here. What it does own, since #68, is the fault lifecycle: a `FaultHandle` holds a subscription per armed rule, and the lifecycle keeps a ledger of the rules armed **through it** and removes them (`disarmAll`) when the handle closes. The ledger cannot see a rule armed directly through the raw port, so the raw port stays a lower-level path, now behind the explicit `spi()` accessor, whose rules the caller removes itself.

| The handle offers | Which is |
| --- | --- |
| `bootstrapEndpoints()` | what the session advertises (ADR-0011, `BrokerEndpoints`), returned as it is: never rewritten for a network the spec did not configure |
| `mutations()` | the session's port. An operation the session does not support throws `BackendError.CapabilityMissing`, never a no-op |
| `faults()` | the **tracked lifecycle** and the ordinary way to arm (ADR-0015): typed handles over the session's ports with hit counts and bounded waits for request rules, connection-rule handles, hold handles and a ledger of both rule families with `disarmAll(scope)`. It is mandatory on the handle (never a default that throws): a backend without fault arming is refused when the cluster is opened |
| `spi()` | the explicit escape hatch for a backend author: `rawFaults()` (the untracked `FaultInjectionPort`, whose rules the caller removes) and `session()`. Not the ordinary path |
| `observations()` and the `ReplayPosition` and `EventTrace` of ADR-0006 | the existing observation model; the handle invents no second one |
| `capabilities()` | what this session supports (`runtimeCapabilities()`), and the compatibility it presents (ADR-0007) |
| `close()` | releases the session; idempotent, valid in any state, and the id is never reused (ADR-0011) |

**Opening can fail, and says why.** What the caller needs is declared at open: the required capabilities and compatibility. An opening returns a sealed result with the kinds of `ScenarioOutcome` that can happen before anything runs: opened, `Unsupported` (naming the missing ids and the stage), `Inapplicable`, `Cancelled` (kept apart from an infrastructure error, as `ScenarioExecutionService` keeps it, during negotiation and start alike), or an infrastructure error. None of them is a pass, a failure or a skip, and an unsupported platform or a handshake mismatch is an infrastructure error, not `Unsupported` (ADR-0008 C). A caller's invalid arguments are rejected where the request is built, with `IllegalArgumentException`, and the contract says so; they are not an opening outcome. A declared requirement is what makes absence visible **before** provisioning; it does not restrict the handle, which still throws on anything the session cannot do.

**What the handle does not do.** It runs no steps, evaluates no assertions and classifies no outcome: the caller's own test decides what passed. It does not wait for or complete a trace: a trace read through it is a live prefix (ADR-0006), so "never happened" is not something a caller can conclude from an open handle. *(Superseded in part by the amendment, P5: the handle does not wait for or complete a trace **unless the caller invokes `await` or `finish()`**, which compose existing contracts. That a trace read from an open handle is a live prefix, and that a closed session never makes a trace complete, stand.)*

**`close()` only releases.** It returns nothing and is idempotent. Closing does not by itself give the caller a complete observation stream: completeness is what `ObservedTrace` already requires (a subscription that completes normally, with continuous sequence numbers and no loss), and a caller who wants to assert that something never happened must **subscribe early, keep what it receives, drain after closing and check that the stream completed** before any negative assertion. The handle's documentation says exactly that. A later `finish()` that closes and returns a terminal result is a convenience and not part of #97; if it is added, it must distinguish a complete trace from observation loss, cancellation and an infrastructure failure, and can never build a completed trace from the mere fact that the session was closed. *(Superseded in part by the amendment, P2: `finish()` is now decided, and `close()` "only releases" when `finish()` is not used. The last clause stands.)*

### B. Public boundary

`OpenCluster`, `ClusterHandle`, the opening result and the opening request are public API in `application.port.in` and `domain`, and `KestrelBootstrap.openCluster(registry, backendName, config)` is the composition entry, beside `executeScenarioOn`. **No gRPC, protobuf, kfake, sidecar or launcher type appears in any public signature**; `PublicApiBoundary` (ADR-0008, #77) enforces it, as it does for the rest. The service that implements the port is internal (`application.service`). A caller names a backend by registered name and supplies a `Map<String,String>` of its settings, exactly as `executeScenarioOn` does.

### C. The launcher lives behind the backend provider

ADR-0008 already fixes what the launcher does (a cache keyed by version and checksum, verification before launch, a startup line that reports the loopback address, a `Negotiate` health check, one process per registry shared by its sessions (C2), an error naming the platform, an external executable or address as options). This ADR fixes where it sits and what the consumer does:

- The kfake `BackendProvider` (in the `kestrel-backend-kfake` artifact, with the gRPC adapter, in a package of its own) **launches and shares the sidecar when no address is configured**. `openCluster("kfake", Map.of())` therefore works from a project that depends only on the published artifacts and has the platform's sidecar artifact on its runtime classpath (ADR-0008 C, alpha), with no Go toolchain and no test-only property.
- The launcher is an implementation detail of the provider: not in the core, not in the ports, not in any signature of B. Replacing the backend replaces it.
- A new production module is **discovered by the architecture rules** from the Gradle project graph (#76) and its public package is added to the designated list.

### C2. Who owns the shared process, and how it is shared

One sidecar process serves many handles (ADR-0008 C), so it needs an owner that is reachable through the public API without a launcher type appearing in it. Ownership is **scoped to a registry, not to the JVM**: `BackendRegistry.discover()` can be called any number of times, and a JVM-wide pool would need reference counting across registries that know nothing of each other, with the question of what one registry's `close()` does to another's sessions.

- **Each `BackendRegistry` owns the processes it launched, and no other registry shares them.** Two registries in one JVM start two sidecars even for the same executable and options; closing one stops only its own processes and cannot touch the other's sessions. "One process per JVM" in ADR-0008 means one per registry, and a program that wants one process holds one registry (the common case, and what the JUnit adapter will do for a test run). The registry becomes the public lifecycle owner (`AutoCloseable`, in `bootstrap`); `registry.close()` is the **normal, explicit shutdown**. A registry obtained from `discover()` and held for the life of a test run is the common case; a JVM shutdown hook is a backstop, never the mechanism a test relies on.
- **Closing the last handle does not stop the process.** It stays reusable until the owner shuts down, because starting one is the slow part and sessions already isolate tests from each other. Only the owner's shutdown stops it.
- **Within a registry, sharing is decided by what makes a process different**: the resolved executable (its version and checksum, or the explicit path) and the options that change how it runs. A request whose settings differ **does not reuse** a process started with others; it gets its own, and two settings that cannot both be honoured are an infrastructure error rather than a silent reuse of the wrong process. An address the caller supplied is never launched or stopped (ADR-0008 C) and never shared with a launched one.
- **A registry's shutdown covers everything it handed out**, `executeScenarioOn` as much as `openCluster`. An `ExecuteScenario` obtained from the registry cannot start a session after the registry is closed (the run is an infrastructure error, never a hang or a pass), and a scenario already running when shutdown begins is cancelled, so its outcome is `Cancelled` or an infrastructure error and never a pass, and shutdown waits, within the bound of D, for it to leave the process.
- **Concurrency.** Opens, runs, closes and shutdown are serialised against the registry's state: two concurrent first opens start one process, not two; an open that races a shutdown either completes before it or fails; nothing is opened on a process that is stopping.
- **When shutdown begins with handles outstanding**, the owner first closes their sessions (ADR-0011: valid in any state), then stops the process. A handle used afterwards throws a typed "closed" error (the `BackendError` hierarchy has none today, so the implementation adds one and documents it; the name is not decided here), and an observation in progress ends without any promise that its trace is complete (above). Shutdown is idempotent and bounded (D).

### D. Lifecycle, and orphan prevention (resolving ADR-0008's open question)

The three lifetimes of ADR-0008 C stay: a **handle** (a session) ends when it is closed or its control connection is lost; the **process** belongs to the launcher that started it and is stopped on an explicit shutdown, never by a lost connection; a process the launcher did **not** start is never stopped by KESTREL.

For an owner that dies without cleaning up, a locally launched sidecar **watches its standard input and exits when it reaches end of file**. The launcher starts the process with a pipe whose writing end it keeps **for as long as it owns the process** and never writes to or closes while any session could be active; end of file is when every writer of the pipe is gone, which the operating system arranges when the owning JVM terminates, normally or not. This needs no heartbeat, no clock and no platform-specific parent or job-object handling, and is not inferred from a lost control connection. It is enabled by a flag only the launcher passes, so a sidecar someone starts by hand, or one attached to a terminal, is unaffected.

What this does **not** cover, stated rather than hidden: a JVM that is alive but hung never closes the pipe, and a writer handle inherited by another process keeps it open. Neither justifies a heartbeat or per-platform supervision now; they are limits of the signal, and the launcher takes care not to leak the handle to children it starts.

On end of file the sidecar **closes its sessions and its listeners and exits, in bounded time even if a graceful close cannot finish**, so that a dead owner leaves no process, no listener and no port. The launcher also **drains the child's standard output and error** for the whole life of the process (into a bounded buffer kept for diagnostics): an output pipe nobody reads fills, blocks the sidecar and would stop it from ever noticing end of file or shutting down. An explicit shutdown waits a documented time for the process to exit and then terminates it, and reports that it had to.

### E. Control-plane security is part of the contract, not a detail

- The control plane stays **loopback-only** (ADR-0010; the sidecar's `requireLoopback`), whatever the data plane binds. A cluster whose spec binds its brokers to another interface for a container (#83) changes the data plane only.
- The launcher passes loopback addresses only and offers **no option to widen** the control plane. A configured "already running" address must be loopback too; a remote backend would need authentication and TLS first, which ADR-0010 leaves open and this ADR does not open.
- The handle **never exposes the control address**, the channel or the process. A consumer receives bootstrap endpoints and the ports of A, nothing with which to talk to the sidecar directly.

A regression test that a non-loopback data-plane bind leaves the control plane on loopback is wanted and may land separately (#55); this ADR makes it a requirement of the launcher regardless.

### F. A real out-of-process consumer is the acceptance

An API that works only from inside this repository's test fixtures would look usable and not be. The acceptance of #97 is therefore a **separate project that depends only on the artifacts `:kestrel-dist:verifyDistribution` stages**: it opens a cluster through the public API, runs an unmodified Kafka client **in another process**, adds and removes a broker under it, and reads the log independently, as `ClientRecoveryTest` does. That fixture is the one #32 reuses for the packaged smoke test and the release acceptance, so the two do not diverge.

**The release gate is split, not weakened.** The `launcher` gate today also says the JUnit API is missing, and ADR-0008's alpha criterion is a deterministic **scenario** run by an unmodified client. A cluster handle proves neither the JUnit adapter nor a scenario through the packaged artifacts. So `launcher` (#97) is narrowed to the sidecar launcher and the programmatic cluster API, which this issue satisfies and which is removed when the fixture of F passes; a separate mandatory gate, `consumer-adapters`, kept the JUnit 5 adapter and a scenario through it until they existed (it left `pending-gates.properties` in #99). The #32 gates keep their own obligations (a smoke test from a clean project without Go; the first-alpha acceptance) and consume the same fixture.

## Alternatives considered

- **Hand out the `ClusterSession` directly.** Smallest, and it skips the gate: no compatibility settlement, no preflight, no named requirements, no ownership, so an unsupported cluster would be discovered by the first failing call, in the middle of someone's test. Rejected.
- **A scenario whose workload just waits.** Reuses everything, and turns the runner into a lifecycle manager: the assertions, the completeness proof by closing the session and the outcome all assume the scenario ends the run. A cluster that stays open for someone else's test is not a scenario, and pretending it is would blur ADR-0012. Rejected.
- **Let consumers speak the control protocol to a sidecar they launch.** It bypasses negotiation, capability gating and the outcome taxonomy, and freezes ADR-0010's wire as the supported consumer contract, which #54 deliberately avoids. Rejected.
- **Make the handle a remote API now (for Go and Node tests).** Needed eventually (#54), and a different decision: a host process, a remote-control protocol, a scenario definition for non-JVM callers. It should be built on this handle, not designed beside it.
- **Orphan prevention by heartbeat, or by a parent or job object.** A heartbeat needs a clock and a protocol change and fails closed in the wrong direction under a paused JVM; a parent or job object is different on each operating system. End of file on standard input is the one signal every platform delivers when the owner dies. Chosen above.

## Consequences

- A system under test that is run independently can be tested against a KESTREL cluster using only the published artifacts, and the same capability and compatibility gate protects it as protects a scenario.
- Two entry points share one gate, so that gate's input changes from a `Scenario` to a smaller value; `ScenarioExecutionService` is refactored onto it without a change of behaviour. **Before the refactor**, tests pin the negotiation outcomes of the existing scenario path (unsupported at preflight and at runtime, inapplicable, cancelled, an infrastructure error, a variant selected before capabilities are derived, a cluster specification that derives `cluster.endpoints`, `cluster.topic.config` and `cluster.topic.auto-create`); **after** it they must give identical results, and the same specification must be refused identically by `openCluster`.
- A caller can read a live prefix of the trace and conclude something false from it. The handle's documentation says so and says what a negative assertion needs (A); the terminal-result convenience is deferred. *(Superseded in part by the amendment, P2: it is no longer deferred; `ClusterHandle.finish()` is implemented, B1 stage 1.)*
- The sidecar gains a flag, and an end-of-file watch that must be proven on each platform the release builds (a test kills the owner and finds no process and no listener), including that a full output pipe does not stop shutdown.
- `BackendRegistry` becomes closeable and owns the processes it launched, per registry (C2); #97 has a two-registry isolation test and a test that a scenario run after, or during, shutdown ends as described; a registry that is never closed relies on the backstop and the end-of-file watch.
- `launcher` leaves `pending-gates.properties` only when the out-of-process consumer of F exists and passes; `consumer-adapters` stayed until the JUnit adapter and a scenario through the packaged artifacts existed, and left in #99.

## Open questions

- The exact names and signatures; this ADR fixes the boundaries, not them.
- ~~A terminal `finish()` that returns a complete trace or says why it cannot (deferred; see A).~~ Settled by the amendment (P2).
- ~~Whether the session ports are safe for concurrent arming, mutation and observation from several threads of the caller's, which a test with its own application threads will do; if not, the handle documents or enforces it.~~ Settled by the amendment (P3): they are safe.
- How a consumer on Windows and macOS runners is covered before the release builds for them, given that the first release is gated on the platforms it builds (ADR-0008).

## Amendment (accepted at G2, 2026-11-19)

**Status of this section:** **Accepted** at the G2 review of 2026-11-19 (#54, #132), after drafting under the whole-surface policy ([API_DESIGN.md](../policy/API_DESIGN.md)). It **amends** the decision above where it says so under "What it supersedes", and nowhere else. **Implementation:** see the header; the list of what exists and what does not is under "Implementation notes (B1 stage 1)" below. Names and signatures are **illustrative**, not frozen, and are fixed by the first implementing slice together with its contract; the decision is the behaviour, not the spelling. This acceptance covers the handle additions P1 to P7 only (P7 is the refusal of conflicting mutations after `Unresolved`). The state witness, the hold handles and the remote projection are **not** accepted by it: the state witness and the hold handles are decided by ADR-0006, ADR-0015 and ADR-0017, and the remote projection by ADR-0017. The Java and remote mapping it relies on is in [java-remote-mapping.md](../design/java-remote-mapping.md).

### P1. One canonical await, by position, with a typed query and a sealed result

A test that orchestrates its own system under test must synchronise with the cluster **by position in the trace, not by polling**: "from this position, until this match, within this bound". This is one primitive, not several special-purpose waits, and a fault wait is a use of it.

```java
// illustrative; Java 17: instanceof, no pattern-matching switch
interface ClusterEvents {
    ReplayPosition now();                                   // the live position, fixed when read
    Awaited await(AwaitQuery query, Duration bound);        // the ONE canonical await
}

record AwaitQuery(ReplayPosition from, EventMatch match) {} // a closed, serialisable vocabulary, not a lambda

sealed interface Awaited {
    record Matched(ScenarioEvent event, ReplayPosition at) implements Awaited {}
    record TimedOut(ReplayPosition lastObserved) implements Awaited {}        // says nothing about absence
    record Lost(BackendError.ObservationLost loss) implements Awaited {}      // evidence lost, never "did not happen"
    record Closed(ReplayPosition lastObserved) implements Awaited {}          // the handle closed during the wait
}
```

- **`EventMatch` is a closed vocabulary**, built from the filters `EventTrace` already has (event type, request id, rule id, cause, API key, typed field values). Anything expressible in Java must be expressible remotely, so it is data, not a predicate. Whether a general predicate or a closed set of named waits is the right shape is the open question J1 of the journeys record; the decision is the closed vocabulary, extended one filter at a time by a scenario that needs it (P-a stays open).
- **`from` makes a wait that starts late still succeed** if the event already happened (it replays from the position); a position the backend no longer retains is `Lost`, never a silent start from the oldest retained event (ADR-0006).
- **`FaultHandle.waitFired(Duration)` is sugar over `await`**, defined as `await(from(armedAt), matchFaultApplied(ruleId))` and nothing else: it has no semantics of its own, no second wait implementation and no second timeout path. A fault-specific wait that is not reducible to `await` is a defect of the design.
- `TimedOut` and `Closed` are **never** evidence of absence. Absence needs a completed trace (P2).
- Compatibility: the sealed result is closed per release; consumers keep a default branch, and a case added later is a listed pre-1.0 change under ADR-0008, not an unannounced one. The additions to `ClusterHandle` are default methods that throw `BackendError.CapabilityMissing` where the session cannot do them (never a no-op); `ClusterHandle` has one implementer today. See P6.

### P2. The trace finisher, and what "completes a trace" means

ADR-0014 section A defers a terminal `finish()` and says what it must not do: **it can never build a completed trace from the mere fact that the session was closed**. This amendment keeps that and defines the operation.

**"Completed" is exactly ADR-0006's `ObservedTrace`:** a subscription **from sequence 1** that completed normally, with continuous sequence numbers and no loss. It is the same procedure `StepScenarioRunner` follows under ADR-0012: **close the session first, then drain** and wait for the subscription to complete.

```java
FinishedTrace finish();      // closes the cluster, then drains; one-shot

sealed interface FinishedTrace {
    record Complete(ObservedTrace trace) implements FinishedTrace {}
    record Incomplete(Reason reason, List<ScenarioEvent> prefix) implements FinishedTrace {}  // a live prefix only
    enum Reason { LOST, GAP, NO_COMPLETION, CANCELLED, CLOSED_BEFORE_FINISH, INFRASTRUCTURE }
}
```

- **Close-before-drain is not changed.** `finish()` opens a recording subscription **from sequence 1 before** it releases the session, then closes (releases), then waits for that subscription to complete. Closing first is still what makes completion possible; the subscription is merely guaranteed to exist. Memory is bounded by the backend's retention: a trace that outgrows it is `Incomplete(LOST)`, never a silently shortened `Complete`.
- A `finish()` whose **close fails** throws as `close()` does and leaves the handle open (the backend may still hold the session); no trace is returned.
- **Close-before-drain is kept exactly.** The only change is that the subscription from sequence 1 is opened by the finisher **before** the close, so it is guaranteed to exist; nothing is drained before the session is released, and ADR-0012's order is untouched.
- A `finish()` after a plain `close()` returns `Incomplete(CLOSED_BEFORE_FINISH)` with whatever the caller recorded: nothing was subscribed from the start, so completeness cannot be claimed. A caller who wants a negative claim and does not use `finish()` keeps the obligation ADR-0014 already states (subscribe early, keep what arrives, drain after close, check the stream completed).
- A second `finish()` returns the same result (one-shot, recorded); it does not re-close.
- `finish()` returns **evidence**, not a verdict: it classifies no outcome, evaluates no assertion and does not turn `Incomplete` into a failure of the caller's test. A negative claim over a `Complete` trace holds only within its declared observation scope and coverage (ADR-0016 section 7).

### P3. The thread-safety and callback-executor contract

ADR-0014 leaves open whether the session ports are safe for concurrent arming, mutation and observation. Decided:

- **The handle and its ports are safe for concurrent use from several threads.** Each mutating call is linearised per conflict boundary: the Java handle reserves the boundary for the whole call and refuses (before sending, changing nothing) a conflicting mutation that arrives while one is in flight, as the remote host refuses with `busy`, rather than making it wait; independent boundaries run concurrently; **no global total order** across independent requests is promised (ADR-0006). A call racing `close()` either completes before the release or throws `BackendError.Closed`; it never returns success for a released session.
- **`await` runs on the caller's thread** and blocks within its bound. An interrupt is cancellation (ADR-0012): the interrupt flag is preserved and the call throws `BackendError.Cancelled`.
- **Subscriber callbacks** (`Flow.Subscriber`) are signalled per the Reactive Streams rules (serially, never concurrently for one subscriber) on an executor the adapter owns, **never on the caller's thread** and **never while holding a registry or session lock** (the registry's lock guards its own state only). Callbacks must not block on the handle's own `await` or `finish()`. Calling `close()` from a callback is **not** promised: it is promised only after a test proves it returns and does not deadlock (open question P-b).
- **Uncooperative callbacks.** A subscriber that does not request or never returns is that subscriber's problem and is reported, not waited for: closing the session ends its subscription, as ADR-0012 reports an uncooperative workload.

### P4. `Closed` semantics

- The accessors of the ports after `close()` throw `BackendError.Closed`, as now; the values fixed when the cluster opened stay readable.
- `await` **started** after `close()` throws `BackendError.Closed`. An `await` **in flight** when the session closes returns `Awaited.Closed(lastObserved)`: a typed result, so a test in a `finally` or a concurrent thread need not catch to learn what happened. It states nothing about absence.
- `close()` remains idempotent and valid in any state; only a close the backend confirmed makes later closes no-ops (unchanged).

### P5. How this relates to "the handle adds no semantics"

The accepted text says the handle "adds no semantics" and "does not wait for or complete a trace". Read strictly, `await` and `finish()` contradict it. The amendment **refines**, not abandons, the principle:

- The handle adds **no backend-visible semantics** and **no scenario semantics**: it runs no steps, evaluates no assertions and classifies no outcome, and the backend neither knows nor needs to know that `await` or `finish()` exist.
- Every addition is a **client-side composition defined entirely in existing contracts** and states its reduction: `await` is a subscription plus a filter plus a bound (ADR-0006); `finish()` is what the scenario runner does (ADR-0012) returned as evidence; `waitFired` is `await` (P1). **A convenience without a stated reduction is not admitted.**
- The sentence "the handle does not wait for or complete a trace" becomes "the handle does not wait for or complete a trace **unless the caller invokes `await` or `finish()`, which compose existing contracts**".

### P6. Pre-1.0 compatibility practice (decided at G2, #132)

These rules govern every handle or port addition of this amendment and the slices after it; ADR-0008 stays the accepted policy and this is how it is applied before 1.0. After 1.0 the sealed-type rule of ADR-0008 applies unchanged.

- **Keep, and add beside.** `ClusterMutationPort.execute` is **kept** as it is (same method descriptor); a result-returning operation is added under a **separate name**, with a default that delegates to `execute`. Neither the SPI nor its callers break.
- **Default methods that throw.** A method added to an existing interface is a `default` method that throws `BackendError.CapabilityMissing` (never a no-op, ADR-0004), so existing implementers neither fail to compile nor link-fail.
- **Successor types.** A richer result is a new type beside the old one (for example a successor to `ArmedRule`), which stays available; an existing record's components and canonical constructor are not changed.
- **Listed breaks.** Adding a component to an existing record, adding a case to a sealed hierarchy and removing a public type (as `ResetCluster` was removed, #68) are **pre-1.0 breaks**: allowed, and each is listed in the release notes (ADR-0008). They are never unannounced and are not to be assumed non-breaking.

### P7. After an effect-unknown mutation (decided at G2)

A mutating call on a port that ends with `BackendError.Unresolved` (a mutating call was sent and the backend or connection could not say whether it took effect; `docs/design/java-remote-mapping.md`, section 2.2) leaves the state of its target unknown. **The Java handle refuses a conflicting mutation, on the same conflict boundary, after an `Unresolved` until the effect is reconciled or the session ends**, as the remote host does (`unresolved-conflict`, ADR-0017). A refusal changes nothing. How the caller reconciles in Java (by trace evidence or a state witness; Java mutations carry no idempotency key) and the type of the refusal are chosen with B0 and the first implementing slice; the rule, not that mechanism, is decided.

### What it supersedes

Only: the sentence of section A beginning "It does not wait for or complete a trace", the paragraph "`close()` only releases" when `finish()` is used, the Consequence bullet on reading a live prefix, where it calls the terminal-result convenience deferred, and the open questions on `finish()` and on concurrent use; each is marked where it stands. Section A's rule that a closed session never makes a trace complete is **kept**. ADR-0012's order of closing before draining is **kept**. P5 refines "the handle adds no semantics" as stated there.

### Implementation notes (B1 stage 1, #54)

The first implementing slice fixed these spellings and limits where the accepted text left them open. Each is the most conservative reading, and each can be changed by a reviewer without changing the accepted behaviour.

- **Where it lives.** `application.port.in`: `ClusterEvents` (`await`), `AwaitQuery`, `EventMatch`, `Awaited`, `FinishedTrace`; the handle gains `events()` and `finish()` as `default` methods that throw `BackendError.CapabilityMissing` (P6). The implementation is in `ClusterOpeningService`'s handle, so every backend gets it without a new port method.
- **`now()` is not implemented.** The observation port (`Flow.Publisher`) reports no position, so a "live position fixed when read" cannot be read without changing the SPI. A position is a sequence the caller has seen (`ReplayPosition.from(n)`, which is what `Awaited.Matched.at` and `TimedOut.lastObserved` return) or `ReplayPosition.live()`. Remotely the same need is met by the cursor of the `Subscribed` message. Whether the SPI should grow a position read (an additive default method, P6) is an open question, not decided here.
- **`EventMatch`** carries the type, request, rule, cause and (for `RequestObserved`) API key filters; **typed field values are not in the vocabulary yet**. Every present filter must hold, and an event without the attribute a filter names does not match.
- **`FinishedTrace.Complete` carries a domain `EventTrace`** (built with `EventTrace.completed`), not the application-internal `ObservedTrace`, so the type is public and carries ADR-0006's questions. A recorded trace that is gap-free but not a coherent trace (a wrong cause) is `Incomplete(INFRASTRUCTURE)`, never `Complete`.
- **A gap or an evicted position during `await` is `Awaited.Lost`** (a gap is lost evidence), with the requested and the next received sequence; any other stream failure is thrown as the `BackendError` it is (a non-`BackendError` is a `TransportFailure`). A sequence skipped while draining is `Incomplete(GAP)`.
- **`finish()` drain bound.** The wait for the stream to complete after the release is bounded: `ClusterOpeningService.DEFAULT_FINISH_DRAIN` (30 s, ADR-0012's default), settable by the constructor. A stream that does not complete in time is `Incomplete(NO_COMPLETION)`. P-d (a caller-supplied cap on the recorded prefix) stays open.
- **`finish()` and a concurrent `close()`.** `finish()` after a plain `close()` is `Incomplete(CLOSED_BEFORE_FINISH)` with an empty prefix (the handle recorded nothing); `finish()` is serialised, and a `finish()` that threw because the release failed records nothing and may be retried.
- **Not done:** `FaultHandle.waitFired` still has its own per-rule subscription instead of being defined as `await(from(armedAt), faultApplied(rule))` (P1); a test that a `Flow.Subscriber` callback may call `close()` (P-b); the remote projection is ADR-0017's.

### Open questions (not decided by the acceptance)

- **P-a.** Is the closed `EventMatch` vocabulary enough for W16 and W19, or is a general predicate needed (J1)?
- **P-b.** May `close()` be called from a subscriber callback? The draft promises it only after a test.
- **P-c (resolved at G2).** A second `finish()` returns the previously recorded result (P2); it does not throw `Closed`.
- **P-d.** Should the finisher cap the recorded prefix by a caller-supplied bound in addition to the backend's retention?

<a id="owned-process-death-and-cached-ports-proposed-clarification"></a>

### Owned process death and cached ports

OS-confirmed death of the specific owned sidecar is sufficient evidence of resource release, not of observation completeness. External address unreachability is not proof of death. Cached session ports check admission on invocation, including during close; a failed close leaves ownership and retry available as above. Interruption is restored after bounded child cleanup and output-drain termination.

The host retains failed unpublished-handle releases in host ownership as well as registry ownership and exposes shutdown failure; the registry remains the final owner. It does not claim that arbitrary calls already admitted can be safely killed, or that direct port invocation and close are globally serialized. See ADR-0017's shutdown contract.

## Amendment: result-bearing direct mutations (accepted, implemented)

`ClusterMutationPort.executeWithResult` returns the effect the backend established (`BrokerAdded` with the allocated identity, zero included, or `Applied`), behind `cluster.mutation.result.<kind>`, with the same conflict guard as `execute`. A missing or mismatched result is an unresolved effect, never a success. A result is not an independent witness. Implemented for the kfake kinds add-broker, remove-broker, create-topic, delete-topic and move-leader.
