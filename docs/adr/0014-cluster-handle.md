# ADR-0014: The cluster handle, for tests that orchestrate their own system under test

**Status:** Proposed (#97). It builds on ADR-0001 (dependency rule), ADR-0003 (the ports), ADR-0004 (capabilities and the no-silent-pass rule), ADR-0006 (observation), ADR-0007 (compatibility), ADR-0008 (consumer API, distribution and the launcher) and ADR-0010 (the control protocol), and resolves ADR-0008's open question on orphan prevention. It adds no scenario semantics.

**Implementation:** Planned. Nothing here exists yet; #97 implements it.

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

A new inbound port, `OpenCluster`, opens a cluster and returns a **`ClusterHandle`**. The handle is what the issue calls a session; it is not named so, because `ClusterSession` is already the backend's outbound port. Both entry points go through the **same gate**: the compatibility negotiation of ADR-0007, the capability preflight before anything is provisioned, and the runtime check after start. They share the code, not a copy of it, so the two can never disagree about what a backend supports. The gate's input is today a `Scenario`; it becomes a small domain value that says what a user of a cluster needs (the cluster specification, the required capabilities, the compatibility requirements and the client profile), which a `Scenario` supplies for itself and an opener supplies directly. Scenarios, steps, the runner and `executeScenarioOn` are unchanged and stay.

The handle **adds no semantics**. It exposes the ports a session already has, and the rule that holds for them holds here:

| The handle offers | Which is |
| --- | --- |
| `bootstrapEndpoints()` | what the session advertises (ADR-0011, `BrokerEndpoints`), returned as it is: never rewritten for a network the spec did not configure |
| `mutations()`, `faults()` | the session's ports. An operation the session does not support throws `BackendError.CapabilityMissing`, never a no-op |
| `observations()` and the `ReplayPosition` and `EventTrace` of ADR-0006 | the existing observation model; the handle invents no second one |
| `capabilities()` | what this session supports (`runtimeCapabilities()`), and the compatibility it presents (ADR-0007) |
| `close()` | releases the session; idempotent, valid in any state, and the id is never reused (ADR-0011) |

**Opening can fail, and says why.** What the caller needs is declared at open: the required capabilities and compatibility. An opening returns a sealed result with the kinds of `ScenarioOutcome` that can happen before anything runs: opened, `Unsupported` (naming the missing ids and the stage), `Inapplicable`, or an infrastructure error. None of them is a pass or a skip, and an unsupported platform or a handshake mismatch is an infrastructure error, not `Unsupported` (ADR-0008 C). A declared requirement is what makes absence visible **before** provisioning; it does not restrict the handle, which still throws on anything the session cannot do.

**What the handle does not do.** It runs no steps, evaluates no assertions and classifies no outcome: the caller's own test decides what passed. It does not wait for or complete a trace: a trace read through it is a live prefix (ADR-0006), and only a closed session gives a complete one, so "never happened" is not something a caller can conclude from an open handle. Documentation says so.

### B. Public boundary

`OpenCluster`, `ClusterHandle`, the opening result and the opening request are public API in `application.port.in` and `domain`, and `KestrelBootstrap.openCluster(registry, backendName, config)` is the composition entry, beside `executeScenarioOn`. **No gRPC, protobuf, kfake, sidecar or launcher type appears in any public signature**; `PublicApiBoundary` (ADR-0008, #77) enforces it, as it does for the rest. The service that implements the port is internal (`application.service`). A caller names a backend by registered name and supplies a `Map<String,String>` of its settings, exactly as `executeScenarioOn` does.

### C. The launcher lives behind the backend provider

ADR-0008 already fixes what the launcher does (a cache keyed by version and checksum, verification before launch, a startup line that reports the loopback address, a `Negotiate` health check, one process per JVM shared by every session, an error naming the platform, an external executable or address as options). This ADR fixes where it sits and what the consumer does:

- The kfake `BackendProvider` (in the `kestrel-backend-kfake` artifact, with the gRPC adapter, in a package of its own) **launches and shares the sidecar when no address is configured**. `openCluster("kfake", Map.of())` therefore works from a project that depends only on the published artifacts and has the platform's sidecar artifact on its runtime classpath (ADR-0008 C, alpha), with no Go toolchain and no test-only property.
- The launcher is an implementation detail of the provider: not in the core, not in the ports, not in any signature of B. Replacing the backend replaces it.
- A new production module is **discovered by the architecture rules** from the Gradle project graph (#76) and its public package is added to the designated list.

### D. Lifecycle, and orphan prevention (resolving ADR-0008's open question)

The three lifetimes of ADR-0008 C stay: a **handle** (a session) ends when it is closed or its control connection is lost; the **process** belongs to the launcher that started it and is stopped on an explicit shutdown, never by a lost connection; a process the launcher did **not** start is never stopped by KESTREL.

For an owner that dies without cleaning up, a locally launched sidecar **watches its standard input and exits when it reaches end of file**. The launcher starts the process with a pipe it never closes and never writes to; the operating system closes it when the owning JVM dies, however it dies, on every platform Go and Java both run on. This needs no heartbeat, no clock and no platform-specific parent or job-object handling, and is not inferred from a lost control connection. It is enabled by a flag only the launcher passes, so a sidecar someone starts by hand, or one attached to a terminal, is unaffected. On end of file the sidecar closes its sessions, closes its listeners and exits, so a dead owner leaves no process, no listener and no port.

Cleanup is bounded: an explicit shutdown waits a documented time for the process to exit and then terminates it, and reports that it had to.

### E. Control-plane security is part of the contract, not a detail

- The control plane stays **loopback-only** (ADR-0010; the sidecar's `requireLoopback`), whatever the data plane binds. A cluster whose spec binds its brokers to another interface for a container (#83) changes the data plane only.
- The launcher passes loopback addresses only and offers **no option to widen** the control plane. A configured "already running" address must be loopback too; a remote backend would need authentication and TLS first, which ADR-0010 leaves open and this ADR does not open.
- The handle **never exposes the control address**, the channel or the process. A consumer receives bootstrap endpoints and the ports of A, nothing with which to talk to the sidecar directly.

A regression test that a non-loopback data-plane bind leaves the control plane on loopback is wanted and may land separately (#55); this ADR makes it a requirement of the launcher regardless.

### F. A real out-of-process consumer is the acceptance

An API that works only from inside this repository's test fixtures would look usable and not be. The acceptance of #97 is therefore a **separate project that depends only on the artifacts `:kestrel-dist:verifyDistribution` stages**: it opens a cluster through the public API, runs an unmodified Kafka client **in another process**, adds and removes a broker under it, and reads the log independently, as `ClientRecoveryTest` does. That fixture is the one #32 reuses for the packaged smoke test and the release acceptance, so the two do not diverge, and it is what lets the `launcher` gate be removed from `pending-gates.properties`.

## Alternatives considered

- **Hand out the `ClusterSession` directly.** Smallest, and it skips the gate: no compatibility settlement, no preflight, no named requirements, no ownership, so an unsupported cluster would be discovered by the first failing call, in the middle of someone's test. Rejected.
- **A scenario whose workload just waits.** Reuses everything, and turns the runner into a lifecycle manager: the assertions, the completeness proof by closing the session and the outcome all assume the scenario ends the run. A cluster that stays open for someone else's test is not a scenario, and pretending it is would blur ADR-0012. Rejected.
- **Let consumers speak the control protocol to a sidecar they launch.** It bypasses negotiation, capability gating and the outcome taxonomy, and freezes ADR-0010's wire as the supported consumer contract, which #54 deliberately avoids. Rejected.
- **Make the handle a remote API now (for Go and Node tests).** Needed eventually (#54), and a different decision: a host process, a remote-control protocol, a scenario definition for non-JVM callers. It should be built on this handle, not designed beside it.
- **Orphan prevention by heartbeat, or by a parent or job object.** A heartbeat needs a clock and a protocol change and fails closed in the wrong direction under a paused JVM; a parent or job object is different on each operating system. End of file on standard input is the one signal every platform delivers when the owner dies. Chosen above.

## Consequences

- A system under test that is run independently can be tested against a KESTREL cluster using only the published artifacts, and the same capability and compatibility gate protects it as protects a scenario.
- Two entry points share one gate, so that gate's input changes from a `Scenario` to a smaller value; `ScenarioExecutionService` is refactored onto it, behind its own tests, without a change of behaviour.
- A caller can read a live prefix of the trace and conclude something false from it. The handle's documentation says so, and a convenience that closes the handle and returns the complete trace is a likely addition rather than something to leave to callers.
- The sidecar gains a flag, and an end-of-file watch that must be proven on each platform the release builds (a test kills the owner and finds no process and no listener).
- `launcher` leaves `pending-gates.properties` only when the out-of-process consumer of F exists and passes.

## Open questions

- The exact names and signatures; this ADR fixes the boundaries, not them.
- Whether `ClusterHandle` should offer the complete trace on close, or leave it to `ClusterSession.close()` and the observation port.
- Whether the handle needs a way to be handed to another thread of control with a defined owner (the session ports are not documented as thread-safe for concurrent arming and mutation).
- How a consumer on Windows and macOS runners is covered before the release builds for them, given that the first release is gated on the platforms it builds (ADR-0008).
