# ADR-0014: The cluster handle, for tests that orchestrate their own system under test

**Status:** Accepted (#97), after review. It builds on ADR-0001 (dependency rule), ADR-0003 (the ports), ADR-0004 (capabilities and the no-silent-pass rule), ADR-0006 (observation), ADR-0007 (compatibility), ADR-0008 (consumer API, distribution and the launcher) and ADR-0010 (the control protocol), and resolves ADR-0008's open question on orphan prevention. It adds no scenario semantics.

**Implementation:** Partial. Stages 1 to 3 of #97 exist: the scenario path's negotiation outcomes are pinned by tests, the capability and preflight gate is a shared `ClusterGate` (it adds `ClusterSpecification.derivedRequirements()` itself), and the `OpenCluster` port, `ClusterRequest`, the sealed `ClusterOpening`, `ClusterHandle` and `KestrelBootstrap.openCluster` negotiate exactly as scenario execution does, proven against the recording backend. `BackendRegistry` is the lifecycle owner (stage 4A, #97): it is closeable, owns every session started through its backends and every resource a provider hands to its `ResourceScope`, and its shutdown is proven against a controllable backend (races with a start, a provider creation and a running scenario, failed cleanup reported and retried, provider resources kept while a session is unreleased, two registries independent, one `ResourceScope` per registry). The sidecar launcher exists (stage 4B, #97): the `kfake` `BackendProvider` (in `adapters.grpc`, registered through `ServiceLoader`) launches the sidecar on first use, from an explicit executable or the packaged one extracted to a cache and verified against the embedded SHA-256 immediately before it runs, shares one process per registry among backends with the same process-affecting settings, hands it to its registry's `ResourceScope`, drains its output, bounds its shutdown (end of input, then terminate, then kill, reported if it had to go past the first), and refuses a control plane beyond loopback; the sidecar exits when its standard input ends (`--exit-on-stdin-eof`, bounded by `--shutdown-grace`), proven by killing the owning JVM. `kestrel-backend-kfake` now carries the gRPC channel transport as a runtime dependency. Not implemented yet: the out-of-process consumer that uses the packaged artifacts (stage 5), so a packaged executable has been proven by unit tests against synthetic artifacts, not yet from a staged distribution, and the `launcher` release gate stays.

## Context

ADR-0008 describes three ways to consume KESTREL, and all three **run a scenario**: the framework provisions a session, executes steps against it and returns a `ScenarioResult`. That fits a workload KESTREL can start for itself. It does not fit a system under test that someone else runs: a Kafka proxy, a Kafka Streams or Flink job, an application with its own process, lifecycle and assertions. That test needs the opposite arrangement. It needs **a running cluster to point at**, the ability to change it (add or remove a broker, arm a fault) and to look at it (observations) while its own test runs, and it decides for itself what passed.

Today the only public entry point is `KestrelBootstrap.executeScenarioOn`, which owns the whole execution, and nothing outside the test sources launches the sidecar: `SidecarProcess` is test code. The `launcher` gate in `kestrel-dist/pending-gates.properties` is mandatory for exactly that reason.

## Decision

### A. A cluster handle is a second driving adapter's base, next to scenario execution

```text
executeScenarioOn ──► ExecuteScenario ──┐
                                        ├──► CompatibilityGate + preflight ──► ClusterBackend ──► ClusterSession
openCluster ───────► OpenCluster ───────┘
```

A new inbound port, `OpenCluster`, opens a cluster and returns a **`ClusterHandle`**. The handle is what the issue calls a session; it is not named so, because `ClusterSession` is already the backend's outbound port. Both entry points go through the **same gate**: the compatibility negotiation of ADR-0007, the capability preflight before anything is provisioned, and the runtime check after start. They share the code, not a copy of it, so the two can never disagree about what a backend supports. The gate's input is today a `Scenario`; it becomes a small domain value that says what a user of a cluster needs (the cluster specification, the declared capabilities, the compatibility requirements and the client profile), which a `Scenario` supplies for itself and an opener supplies directly. Scenarios, steps, the runner and `executeScenarioOn` are unchanged and stay.

**What is required is derived, not only declared.** `Scenario.requiredCapabilities()` is more than the declared set: it adds what the cluster specification itself asks for (a non-default `BrokerEndpoints` needs `cluster.endpoints`, topic configurations need `cluster.topic.config`, enabled auto-creation needs `cluster.topic.auto-create`), and what steps, assertions and premises ask for. An opener that checked only the capabilities it declared would accept a cluster that an equivalent scenario is refused before provisioning. So the **specification-derived requirements are one piece of shared logic** (in the domain, next to `ClusterSpecification`), and both paths take the union of them and of what the caller declared. Step-, assertion- and premise-derived requirements stay with the scenario and its runner: an opener has none. The shared gate also keeps the **order of ADR-0007**: variants are selected first and capabilities are derived from the variant that was selected, never from the unresolved scenario (`requiredCapabilities()` rejects one for that reason). Both invariants are pinned before the refactor and checked after it (see Consequences).

The handle **adds no semantics**. It exposes the ports a session already has, and the rule that holds for them holds here:

| The handle offers | Which is |
| --- | --- |
| `bootstrapEndpoints()` | what the session advertises (ADR-0011, `BrokerEndpoints`), returned as it is: never rewritten for a network the spec did not configure |
| `mutations()`, `faults()` | the session's ports. An operation the session does not support throws `BackendError.CapabilityMissing`, never a no-op |
| `observations()` and the `ReplayPosition` and `EventTrace` of ADR-0006 | the existing observation model; the handle invents no second one |
| `capabilities()` | what this session supports (`runtimeCapabilities()`), and the compatibility it presents (ADR-0007) |
| `close()` | releases the session; idempotent, valid in any state, and the id is never reused (ADR-0011) |

**Opening can fail, and says why.** What the caller needs is declared at open: the required capabilities and compatibility. An opening returns a sealed result with the kinds of `ScenarioOutcome` that can happen before anything runs: opened, `Unsupported` (naming the missing ids and the stage), `Inapplicable`, `Cancelled` (kept apart from an infrastructure error, as `ScenarioExecutionService` keeps it, during negotiation and start alike), or an infrastructure error. None of them is a pass, a failure or a skip, and an unsupported platform or a handshake mismatch is an infrastructure error, not `Unsupported` (ADR-0008 C). A caller's invalid arguments are rejected where the request is built, with `IllegalArgumentException`, and the contract says so; they are not an opening outcome. A declared requirement is what makes absence visible **before** provisioning; it does not restrict the handle, which still throws on anything the session cannot do.

**What the handle does not do.** It runs no steps, evaluates no assertions and classifies no outcome: the caller's own test decides what passed. It does not wait for or complete a trace: a trace read through it is a live prefix (ADR-0006), so "never happened" is not something a caller can conclude from an open handle.

**`close()` only releases.** It returns nothing and is idempotent. Closing does not by itself give the caller a complete observation stream: completeness is what `ObservedTrace` already requires (a subscription that completes normally, with continuous sequence numbers and no loss), and a caller who wants to assert that something never happened must **subscribe early, keep what it receives, drain after closing and check that the stream completed** before any negative assertion. The handle's documentation says exactly that. A later `finish()` that closes and returns a terminal result is a convenience and not part of #97; if it is added, it must distinguish a complete trace from observation loss, cancellation and an infrastructure failure, and can never build a completed trace from the mere fact that the session was closed.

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

**The release gate is split, not weakened.** The `launcher` gate today also says the JUnit API is missing, and ADR-0008's alpha criterion is a deterministic **scenario** run by an unmodified client. A cluster handle proves neither the JUnit adapter nor a scenario through the packaged artifacts. So `launcher` (#97) is narrowed to the sidecar launcher and the programmatic cluster API, which this issue satisfies and which is removed when the fixture of F passes; a separate mandatory gate, `consumer-adapters`, keeps the JUnit 5 adapter and a scenario through it, and stays until they exist. The #32 gates keep their own obligations (a smoke test from a clean project without Go; the first-alpha acceptance) and consume the same fixture.

## Alternatives considered

- **Hand out the `ClusterSession` directly.** Smallest, and it skips the gate: no compatibility settlement, no preflight, no named requirements, no ownership, so an unsupported cluster would be discovered by the first failing call, in the middle of someone's test. Rejected.
- **A scenario whose workload just waits.** Reuses everything, and turns the runner into a lifecycle manager: the assertions, the completeness proof by closing the session and the outcome all assume the scenario ends the run. A cluster that stays open for someone else's test is not a scenario, and pretending it is would blur ADR-0012. Rejected.
- **Let consumers speak the control protocol to a sidecar they launch.** It bypasses negotiation, capability gating and the outcome taxonomy, and freezes ADR-0010's wire as the supported consumer contract, which #54 deliberately avoids. Rejected.
- **Make the handle a remote API now (for Go and Node tests).** Needed eventually (#54), and a different decision: a host process, a remote-control protocol, a scenario definition for non-JVM callers. It should be built on this handle, not designed beside it.
- **Orphan prevention by heartbeat, or by a parent or job object.** A heartbeat needs a clock and a protocol change and fails closed in the wrong direction under a paused JVM; a parent or job object is different on each operating system. End of file on standard input is the one signal every platform delivers when the owner dies. Chosen above.

## Consequences

- A system under test that is run independently can be tested against a KESTREL cluster using only the published artifacts, and the same capability and compatibility gate protects it as protects a scenario.
- Two entry points share one gate, so that gate's input changes from a `Scenario` to a smaller value; `ScenarioExecutionService` is refactored onto it without a change of behaviour. **Before the refactor**, tests pin the negotiation outcomes of the existing scenario path (unsupported at preflight and at runtime, inapplicable, cancelled, an infrastructure error, a variant selected before capabilities are derived, a cluster specification that derives `cluster.endpoints`, `cluster.topic.config` and `cluster.topic.auto-create`); **after** it they must give identical results, and the same specification must be refused identically by `openCluster`.
- A caller can read a live prefix of the trace and conclude something false from it. The handle's documentation says so and says what a negative assertion needs (A); the terminal-result convenience is deferred.
- The sidecar gains a flag, and an end-of-file watch that must be proven on each platform the release builds (a test kills the owner and finds no process and no listener), including that a full output pipe does not stop shutdown.
- `BackendRegistry` becomes closeable and owns the processes it launched, per registry (C2); #97 has a two-registry isolation test and a test that a scenario run after, or during, shutdown ends as described; a registry that is never closed relies on the backstop and the end-of-file watch.
- `launcher` leaves `pending-gates.properties` only when the out-of-process consumer of F exists and passes; `consumer-adapters` stays until the JUnit adapter and a scenario through the packaged artifacts exist.

## Open questions

- The exact names and signatures; this ADR fixes the boundaries, not them.
- A terminal `finish()` that returns a complete trace or says why it cannot (deferred; see A).
- Whether the session ports are safe for concurrent arming, mutation and observation from several threads of the caller's, which a test with its own application threads will do; if not, the handle documents or enforces it.
- How a consumer on Windows and macOS runners is covered before the release builds for them, given that the first release is gated on the platforms it builds (ADR-0008).
