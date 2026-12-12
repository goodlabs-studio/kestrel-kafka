# ADR-0008: Consumer API, distribution and release strategy

**Status:** Accepted (#30). It states architectural contracts, not method signatures. It preserves ADR-0001 (dependency rule), ADR-0002 (Java core, Go sidecar), ADR-0004 (capability negotiation, no silent pass), ADR-0006 (observation) and ADR-0007 (Kafka compatibility), and refines ADR-0002 and ADR-0010 where it must (see "Consequences"). Where a policy below is marked *proposed*, it is a recommendation within this decision that the implementation does not by itself turn into a separate acceptance.

**Implementation:** Partial. Implemented and verified:

- **Artifacts and verification (#31).** The artifacts of the distribution, `kestrel-core`, `kestrel-backend-kfake`, `kestrel-backend-kfake-sidecar` (one classified jar per platform), `kestrel-junit5` and, since the real Kafka backend ([ADR-0021](0021-real-kafka-backend.md), #299), `kestrel-backend-kafka` (the backend, with no container library) and `kestrel-backend-kafka-managed` (the managed provisioner, which adds one) and, since #344, `kestrel-kafka-actors` (the optional managed workload executor, which declares and never bundles the Kafka client), are assembled and checked by `:kestrel-dist:verifyDistribution` against a local staging repository. The rule that a public type never exposes an internal or generated type (#77, `PublicApiBoundary`, with negative tests on leaking fixtures) and the rule that a published artifact contains no unclassified package (#114: `kestrel-dist/package-classification.txt` is the one home of the public and implementation packages, read by `PublicApiBoundary` and `PackageClassificationTest`, enforced on the jars by `:kestrel-dist:verifyPackageClassification` and proven to bite by `verifyPackageClassificationBites`) are enforced.
- **Launcher, cluster handle and JUnit 5 adapter.** The launcher and the public cluster handle are accepted from the staged artifacts by a separate consumer project ([ADR-0014](0014-cluster-handle.md), #97). The JUnit 5 adapter (`kestrel-adapters/junit5`, #99: `@Kestrel`, the `Scenarios` parameter, one registry per test run owned by the extension) implements the outcome table below as one pure function, `OutcomeMapping`, pinned by tests for every outcome under every policy and run through the JUnit engine.
- **First-alpha criterion (E, #32).** `kestrel-consumer-acceptance` runs a deterministic scenario through the JUnit adapter from the staged artifacts (an unmodified Kafka client, the packaged sidecar, no Go): the pass, a client that does not recover, an unsupported scenario that fails and one that is explicitly aborted. A missing executable, an absent sidecar and a tampered cached executable are failures or are repaired and never a pass; four scenarios run at once on one registry; the build checks that the default cache came from the artifact and that nothing but the cache is left behind, and that no class needs a newer Java than the declared minimum.
- **Pinned consumption (F, #122)** as option 2, a checksummed archive of the staged repository (`:kestrel-dist:pinnedArchive`, consumed by `kestrel-consumer-acceptance/pin/kestrel-pin.sh` by version and SHA-256); `:kestrel-dist:acceptPinnedConsumption` (part of `verifyDistribution`) proves that a corrupted archive, a substituted or missing artifact, a platform the archive does not cover and a missing or too old Java each fail before a scenario can run. The remote host (`kestrel-host`, ADR-0017) is **not** a separately published Maven artifact and has no verification entry in `kestrel-dist`: it travels only in a pin, as a self-contained jar beside the verified repository (`:kestrel-dist:acceptPinnedRemote` runs the Go consumer suite against it), and the pin manifest says `unpublished=kestrel-host-all`.
- **Release automation (#268).** Release Please, `version.txt`, the release workflow and its executable checks, with GitHub Releases as the only destination (see E and [RELEASING.md](../RELEASING.md)); verified by `WorkflowSecurityTest` and `.github/scripts/test-release-flow.sh`. Alpha.1 and alpha.2 are recorded in the release history; alpha.3 remains subject to owner authorization and qualification. Release eligibility is the passing of those checks; real-Kafka conformance coverage (#26) is recorded in the fidelity catalogue and is not a release condition.
- Only `linux-amd64` is exercised by CI.

Not implemented: the CLI and declarative scenario adapters (no module exists; they are introduced when implementation begins), the scenario catalog artifact `kestrel-scenarios` (no module, nothing published), an SBOM, build attestation, a binary API compatibility check against the previous release, a release rehearsal, a private Maven repository and permanent storage of pin archives as release assets of a separate private repository (the last two need the maintainer's approval).

## Context

When this ADR was written (#30) the core, ports, outcomes, compatibility model, control protocol, the kfake sidecar and the scenario runner existed, and an unmodified Kafka producer already passed a scenario against the sidecar (#38). Nothing said how a developer consumes this, which artifacts are public, how the Go backend reaches a user machine, or how releases are versioned. Those choices are cheap now and expensive once interfaces and artifact names are in use. A consumer would have had to wire `bootstrap`, the gRPC adapter, a hand-started sidecar and a `WorkloadDriver` themselves; the contract suite launched the sidecar through a system property that only Gradle sets.

The decisions below are driven by the project's invariants: the scenario catalog and execution semantics are the product and simulators are replaceable; nothing unsupported is ever reported as passing; the framework must not make a developer install Go or Docker to try it.

## Decision

### A. Consumption: three driving adapters over one core

```text
JUnit 5 extension ─┐
Programmatic API  ─┼──► ExecuteScenario (application core) ──► ClusterBackend / ClusterSession ports
CLI + declarative ─┘      (one scenario engine; ADR-0012)
```

JUnit and the CLI are **driving adapters** over `ExecuteScenario`. Neither contains a scenario engine, outcome logic or backend knowledge: both only translate their input into a `Scenario` and the returned `ScenarioResult` into their own reporting.

1. **JUnit 5 is the primary developer-facing integration** (`kestrel-junit5`). A test class declares a scenario, a backend and a workload; the extension owns the backend and session lifecycle.
2. **A programmatic, backend-independent Java API** (in `kestrel-core`) is the base layer, usable from `main`, from other test frameworks and from the JUnit extension itself. It builds a `Scenario`, selects a backend by name or instance, supplies a `WorkloadDriver`, calls `ExecuteScenario.run`, and returns a `ScenarioResult`.
3. **A CLI and declarative scenarios** are a *future* driving adapter for non-JVM applications and external harnesses; no module for either exists. The scenario syntax is deliberately not chosen here; the CLI is expected to run the same catalog and print the same outcome table.

#### Portable authoring and managed workloads (#320)

[ADR-0022](0022-consumer-api-authoring.md) refines the consumer boundary: the public Java facade supports portable definitions and caller-owned native workloads, explicit external control and managed actor execution over the same engine. Managed execution delegates declared client I/O to an executor; it does not take over product lifecycle or change the JUnit outcome policy. Executor support is separate from definition admission and backend capabilities. Native client libraries stay outside the core. The optional `kestrel-adapters/kafka-actors` module is published as the optional `kestrel-kafka-actors` artifact (#344): the consumer registers its provider explicitly and nothing discovers it, it chooses no backend, and which catalogue revisions it can run is decided by admission and executable qualification, never by a list. Its Kafka client dependency is declared, so the consumer's resolution selects the version; the exact-wire operations are qualified against the client version recorded by the qualification runs. Broader native execution coverage remains open. See the [native execution contract](../development/native-actor-execution.md) for implementation and verification limits.

#### The consumer workflow

This workflow is the **scenario-runner mode**: the engine runs the steps and invokes a caller-supplied `WorkloadDriver`. A test that manages its own system under test (its own process, stimuli and assertions) uses the **externally orchestrated mode** instead: `OpenCluster` and `ClusterHandle`, which run no steps and classify no outcome ([ADR-0014](0014-cluster-handle.md); both modes in [ARCHITECTURE.md](../ARCHITECTURE.md#customer-testing-model)). Neither replaces the other.

| A developer needs to | How, as a contract |
| --- | --- |
| Add KESTREL to a project | Test dependencies on `kestrel-junit5` (which brings `kestrel-core`), `kestrel-backend-kfake` and, optionally, a scenario catalog (future: `kestrel-scenarios` is not built), **plus the native sidecar artifact for the platform** (one declared dependency in the alpha, none once platform selection exists; see C). No Go, no Docker, no simulator installed by hand. |
| Select a backend | By name through configuration (`BackendProvider`, discovered in the composition root, never in the core), by default the packaged kfake backend. Selecting another is one setting; a scenario never names a backend. |
| Create and configure a scenario | Build one with the domain types (a reusable catalog is future) (steps, assertions, `ScenarioCompatibility`, variants), and give it a `ClusterSpecification` (brokers, topics, Kafka target). |
| Obtain the Kafka bootstrap address | The workload receives the session `BootstrapEndpoints` (as `WorkloadDriver.run` already does). The extension may also inject them into the test. The address is valid only for that session. |
| Start and stop the application under test | *Scenario-runner mode.* The workload is a `WorkloadDriver`, a caller-supplied adapter that may drive an in-process client or coordinate an external system; KESTREL starts that adapter, never the system itself: the engine starts it at the first observation await, signal await or hold release (or after the steps), bounds it with the scenario deadline, and interrupts it when the run ends (ADR-0012). The developer never starts the cluster or races it. |
| Install faults and wait for observations | Declaratively, as steps (`Inject`, `PrepareObservation`, `AwaitObservation`, `Mutate`). The engine arms rules ahead of the traffic and never sits in the request path (ADR-0003). A developer does not arm through the raw port (`spi().rawFaults()`) directly; the tracked `faults()` lifecycle is the imperative path. |
| Supply workload drivers and recovery assertions | A `WorkloadDriver` plus `ApplicationAssertion`s over the `WorkloadObservations` it returns. Application knowledge stays outside the core (ADR-0012). A driver declares the Kafka client it uses (`ClientProfile`, ADR-0007) so compatibility is evaluated against it. |
| Receive outcomes and diagnostics | A `ScenarioResult`: the outcome, and the variant that was selected with the compatibility reasoning (ADR-0007, #25; the full evidence record is #33). The JUnit adapter renders both in the failure or report. |
| Get deterministic cleanup | Sessions are closed on every exit path (the engine already guarantees this, and a closed id is never restarted). The packaged backend process is released at the end of the test run. See "Backend lifecycle" below. |

#### JUnit outcome mapping (no silent pass)

Only `Passed` is a pass. Every other outcome is visible in the test report and none can turn into a pass.

| Outcome | JUnit result by default | Opt-in | Notes |
| --- | --- | --- | --- |
| `Passed` | Test passes | none | The only passing outcome. |
| `Failed` | Test **fails** (`AssertionFailedError`) | none | Carries the failed assertion results and, for a deadline, the reason. The selected variant is in the message. |
| `Unsupported` | Test **fails** | `SuitePolicy.UNSUPPORTED_IS_SKIP`: the test is **aborted** (`TestAbortedException`) | Names the missing capabilities and the stage (preflight or runtime). The KESTREL outcome stays `Unsupported`; only the JUnit status is `ABORTED`, which is reported distinctly from passed and from a test a developer disabled, so it stays visible in summaries. |
| `Inapplicable` | Test **fails** | `InapplicablePolicy.INAPPLICABLE_IS_SKIP`: **aborted** | The variant does not apply to this Kafka target. Failing by default is deliberate: an unexecuted scenario is an unproven recovery. (Amended: `SuitePolicy.failsBuild(outcome)` with no policy now also fails an `Inapplicable` outcome, so the domain and JUnit defaults agree; skipping is only ever an explicit `InapplicablePolicy.INAPPLICABLE_IS_SKIP`. The outcome itself is never rewritten: a consumer policy decides the build or JUnit status only, and the remote result carries the `inapplicable` kind with no policy.) |
| `Invalid` | Test **fails** | **none** | A scenario or its workload is mis-defined, including a violated runtime premise. Never skippable. |
| `InfrastructureError` | Test **fails** with an infrastructure exception type | none | The backend, its process, transport or observation failed. The cause is attached, and the exception type tells it from an assertion failure. Never converted to `Unsupported`. |
| `Cancelled` | Test **fails** with a cancellation exception type | none | User or harness cancellation. A cancelled run verified nothing, so it is not a pass and not an abort. A JUnit-level timeout or shutdown is reported by JUnit itself. |

JUnit Platform has three execution statuses (successful, aborted, failed), so "fails" above means a `FAILED` execution, and the infrastructure and cancellation outcomes use exception types of their own so a report can tell them from assertion failures; the names are not decided here. There are two reporting layers and a policy touches only one of them: the **KESTREL outcome** (in the `ScenarioResult` and anything built from it) stays `Unsupported` or `Inapplicable` whatever the policy says, and the policy only decides whether the **JUnit execution status** is `ABORTED` or `FAILED` (ADR-0004: a policy changes whether the build fails, never the outcome). A policy is explicit configuration (an annotation attribute or a system property, set where the suite is configured), never inferred from the environment and never defaulted per backend. The adapter must not catch an exception thrown by the core and report it as aborted.

### B. Public artifact boundaries

Artifacts are a small public surface, not one per internal Gradle module. Internal modules keep the Clean Architecture boundaries and the `studio.goodlabs.kafka.kestrel` namespace; ArchUnit keeps checking them where they are, not where they are published.

| Artifact | Contains | Why separate |
| --- | --- | --- |
| `kestrel-core` | domain, application (ports, services, runner), composition root, the compatibility registry adapter, the canonical definition codec (`kestrel-definition`, #525) | **No gRPC**: usable with any backend, and the core stays free of transport dependencies. The definition codec gives Java and the remote host one `definition/v1` digest; it is the one part of the jar that uses protobuf, so protobuf-java is the core's one declared runtime dependency (the domain and the application stay protobuf-free, ArchUnit-checked). |
| `kestrel-junit5` | the JUnit 5 extension | JUnit is optional and never a dependency of the core (ADR-0002). |
| `kestrel-kafka-actors` | the managed Kafka actor executor (`KafkaActorExecutorProvider`) | The Kafka client is optional and never a dependency of the core; the consumer registers the provider, or a remote host names it with `--managed-executor`. |
| `kestrel-backend-kfake` | the gRPC adapter, the sidecar launcher, and the embedded checksums of the binaries | Everything transport-specific, and everything about running the Go process, is here. Replacing the backend replaces this artifact. |
| `kestrel-backend-kfake-sidecar` (classified per platform) | the native executable | See C. |
| `kestrel-scenarios` *(future, not built)* | the scenario catalog | Versioned with the core, but a catalog can grow without touching it. |
| `kestrel-bom` *(open)* | version alignment | Only if coordinated versioning is not enough for consumers. |

`kestrel-core` is **assembled** from several source modules into one published jar, so internal boundaries are not exposed as artifact boundaries (alternatives below). The gRPC adapter lives in the backend artifact because it is the kfake backend's client, and that is what keeps `kestrel-core` transport-free for a future in-process Java backend.

**What is stable public API, and what is internal.** *Public:* the domain types a scenario and its outcome are made of (`Scenario`, steps, assertions, `ScenarioOutcome` and `ScenarioResult`, capability, compatibility and outcome types), the inbound ports (`ExecuteScenario`), the outbound ports a *backend author* implements and a *workload author* supplies (`ClusterBackend`, `ClusterSession`, `BackendProvider`, `WorkloadDriver`, and the ports they hand out), the JUnit extension's annotations and configuration, and the launcher's options. *Internal:* everything in a package named `internal`, generated wire types (`..wire..`), service implementations and the runner's internals, the composition wiring, the Go sidecar's packages, and the control-protocol schema as a Java API (the protocol itself is versioned separately, see D).

It is enforced, not documented: an ArchUnit rule fails the build if a public type exposes an internal or generated type in its signature, or if a published artifact contains a package that is not classified; and the sealed hierarchies that consumers switch over (outcomes, steps, rule actions) are treated as public contracts, so **adding a variant is a breaking change** after 1.0 (a consumer's exhaustive handling must be told). Before 1.0 there is no compatibility promise, but every breaking change is listed in the release notes. At 1.0 a binary-compatibility checker (for example japicmp or Revapi) joins the release checks for the public packages.

### C. Distribution of the Go backend

**Goal experience:** no local Go compiler, no manually installed simulator and no Docker for the local kfake backend. The framework manages startup, port allocation, health checking, shutdown and cleanup. Binaries are versioned, platform-specific artifacts. A configurable executable path exists for development and restricted environments. An unsupported OS or architecture fails explicitly.

| Option | Verdict |
| --- | --- |
| **Platform-classified Maven artifacts** (`kestrel-backend-kfake-sidecar:<version>:linux-amd64` and so on), one resolved by the consumer build | **Recommended.** It reuses what Maven and Gradle already do (the project itself fetches `protoc` this way), is cacheable and mirror-friendly, and works in restricted networks that already allow a Maven mirror. Since #268 the artifacts reach a consumer in the pinned distribution archive (F) attached to the GitHub Release, not from Maven Central. |
| All executables bundled as resources inside one jar | Simple to consume, but the sidecar is ~28 MB per platform, so five platforms is over 100 MB in every consumer. Acceptable only as a convenience "all platforms" artifact. |
| Download from GitHub Releases on first use | Needs network at test time, a cache, and proxy and offline handling; adds a second trust path. A later fallback at most. |
| Build from source on the user machine | Requires Go 1.26 and a C compiler for the race tests. The opposite of the goal. |
| Docker image | Heavy, not available in many CI and developer setups, and unnecessary for a single static binary. Remains the likely route for the *real Kafka* reference of conformance (ADR-0009), not for kfake. |

**Initial solution (implemented):** classified Maven artifacts for a small, explicit platform list (`linux-amd64`, `linux-arm64`, `darwin-arm64`, `darwin-amd64`, `windows-amd64`). No custom installer or distribution service. All five platforms are built, packaged and checksummed; only `linux-amd64` is exercised by CI, and the others are labelled experimental (E).

**Who resolves the native artifact, and when.** A plain dependency on `kestrel-backend-kfake` cannot choose a platform classifier, and the launcher cannot run a binary the build never resolved, so this ADR fixes the contract in two stages:

- **Alpha (the public contract until a helper exists): the consumer declares it.** The consumer adds one more test-runtime dependency, `kestrel-backend-kfake-sidecar` with the classifier of their platform, from a documented snippet (a Gradle build can derive the classifier from `os.name` and `os.arch`, the way this repository already resolves `protoc`; a Maven build uses the profile or property for its platform). **The consumer build resolves it, at dependency resolution, before any test runs**; it ends up on the test runtime classpath, and the launcher finds the executable there (at a fixed resource path inside the artifact) and extracts it. The user configures exactly one extra dependency line. If the launcher finds no sidecar on the classpath and no external path or address is configured, it fails with an `InfrastructureError` that names the platform it detected, the dependency to add and the external-path option; it never searches the network.
- **Beta and later (preferred): the build selects it.** Publish Gradle Module Metadata with operating-system and architecture attributes (and a Gradle helper, with an equivalent documented profile for Maven), so the two-dependency experience above works and the right native artifact is chosen at resolution time. This is added when the alpha is proven, because it adds tooling; the launcher contract does not change.

The first-alpha acceptance criterion is achievable in the first stage: an external project with the declared dependencies runs the scenario with no Go and no Docker and without KESTREL source.

**Integrity.** The release records the SHA-256 of each executable; `kestrel-backend-kfake` embeds the list. Before first launch the launcher extracts the executable to a cache directory keyed by version and checksum, verifies the checksum, marks it executable, and launches only the verified file; a mismatch is an error naming both digests, never a launch. The same digests are published in GitHub Releases next to the binaries (E). An external executable path is **not** checksum-pinned (the developer owns it), but it is still subject to the handshake in D.

**Backend lifecycle (the launcher is responsible for):**

- **Start and port allocation.** The sidecar is told to listen on a loopback port it chooses and reports the address it got (it already prints `listening <address>`; this line becomes a documented startup contract). Nothing is bound to a non-loopback interface.
- **Health check.** The process is healthy when `Negotiate` succeeds within a timeout. The launcher reports the process output if it does not.
- **Sharing.** One process serves many sessions (ADR-0002, ADR-0011), so the launcher starts one lazily per test run and sessions provide isolation; it is not restarted per test. "Per test run" means per `BackendRegistry` ([ADR-0014](0014-cluster-handle.md) C2): a registry owns the processes it launched, two registries in one JVM do not share one, and a run uses one registry. The process belongs to the launcher that started it (next bullet), not to any one control connection.
- **Shutdown, cleanup and who owns the process.** Three lifetimes are kept apart. A **session** is released when it is closed or when the control connection that owns it is lost (ADR-0011, already implemented); a lost connection never stops the process, because other connections may be using it and a client may reconnect. The **process** is owned by the launcher that started it: an explicit shutdown closes the remaining sessions and stops it. If the **owning JVM dies unexpectedly**, a locally launched sidecar must eventually exit on its own (orphan prevention), and how it detects that is an open question below. A backend the launcher did **not** start (an explicit address) is never stopped by KESTREL, whatever happens to a connection. The cache directory is the only thing left behind, by design.

| Event | Required behavior |
| --- | --- |
| A control connection is lost | The sessions that connection owns are released. The process keeps running. |
| The launcher shuts down explicitly | Remaining sessions are closed and the process it launched is stopped. |
| The owning JVM terminates unexpectedly | A locally launched sidecar eventually exits. |
| A connection to an externally managed backend is lost | The backend is never terminated by KESTREL. |
- **Configuration.** An explicit executable path (setting or system property) for development and restricted environments, and an explicit "already running" address for a backend someone else operates.
- **Unsupported platform.** An OS or architecture with no artifact fails at backend creation with an `InfrastructureError` that names the platform, the supported list and the external-path option. It is not `Unsupported` (that is a capability verdict, ADR-0004) and it is never a skip.

### D. Versioning and protocol compatibility

Four versions are distinct, move independently, and are never merged into one identifier:

| Version | What it says | Where it lives |
| --- | --- | --- |
| **KESTREL release** | the Java artifacts and the sidecar (and, in future, the scenario catalog), released together | SemVer, in artifact versions and in the sidecar `Negotiate` reply |
| **Backend / control-protocol version** | which messages and semantics the Java adapter and a backend speak | negotiated per connection (ADR-0010), currently 1 to 2 |
| **Kafka release compatibility** | what Kafka behavior a cluster presents and a scenario requires | `KafkaTarget`, profiles and requirements (ADR-0007) |
| **Client library version** | which Kafka client the workload runs | the workload `ClientProfile` (ADR-0007) |

Capabilities (ADR-0004) are a fifth, independent axis: what a backend can do under that protocol, negotiated at preflight and runtime. Neither the KESTREL release nor the protocol version implies a capability, and Kafka compatibility never goes inside a capability id.

**Policy (proposed):**

- **Coordinated versioning.** The Java components, the scenario catalog and the sidecar share one KESTREL release number, released together. SemVer, with pre-1.0 free to change quickly: a minor release may break, and every break is in the release notes. **How this is applied to the Java API before 1.0 (decided at the G2 review of 2026-11-19, #132):** keep an existing method and add a separately named one beside it, add methods to existing interfaces as `default` methods that throw `CapabilityMissing`, add a successor type rather than changing a record, and list as pre-1.0 breaks the addition of a record component, the addition of a case to a sealed hierarchy and the removal of a public type. The rules are in [ADR-0014](0014-cluster-handle.md), amendment P6; this refines the policy and changes no rule of it.
- **Explicit negotiation.** The control-protocol version is negotiated before anything else (as implemented); an incompatible backend is rejected before any scenario runs, naming both ranges.
- **Matching releases required until proven wider, for the bundled kfake backend.** The existing handshake has no separate KESTREL-release field and none is added: `NegotiateResponse` carries `backend_name` and `backend_version`. For the **bundled production kfake backend**, `backend_version` *is* the coordinated KESTREL release (the release build stamps it into the executable; the `0.1.0-dev` default is a development value, and a release check verifies the stamp). The launcher requires, for a backend named as the kfake backend, `backend_version` to equal the framework release. The packaged sidecar matches by construction; an external kfake executable of another release is refused unless the developer opts in explicitly. This is relaxed only when contract tests demonstrate a wider compatible range, and then the range is a stated rule, not an assumption.
- **Other backends are not forced onto KESTREL numbering.** A future or third-party backend has its own implementation version in `backend_version`, which need not equal any KESTREL release. Its compatibility is governed by the control protocol it speaks (negotiated), the capabilities it advertises and proves (ADR-0004) and an explicit compatibility policy of its adapter, never by comparing its version number with the framework.
- **No decision on a version string.** Where compatibility depends on behavior, it is a capability or a compatibility fact, not a comparison of release numbers.

### E. Release policy

| Stage | Version form (*proposed*) | Purpose and guarantee |
| --- | --- | --- |
| Snapshot | `x.y.z-SNAPSHOT` | A development build, `<version.txt>-SNAPSHOT`; never published; no guarantee. |
| Alpha | `x.y.z-alpha.n` | Public, first consumable, API and artifact names may change. |
| Beta | `x.y.z-beta.n` | Shape settled, fixes only, public API changes need a reason. |
| Stable | `x.y.z` (1.0 first) | SemVer promises for the public API of B; binary-compatibility gate on. |

- **Mechanism (decided in #268).** Release Please maintains the release PR and `version.txt` (the single version; a development build is `<version.txt>-SNAPSHOT`). **Merging the release PR is the only human authorization**: a workflow builds and verifies the exact release commit, uploads to a draft GitHub Release and publishes it, which creates the tag. The procedure, the version transitions and the failure handling are in [RELEASING.md](../RELEASING.md).
- **Destination: GitHub Releases only.** The release carries the sidecar executable of each platform, the pinned distribution archive of F (which holds the Java artifacts as a Maven repository, and the remote host), `SHA256SUMS`; the release notes are Release Please's. Maven Central publication, the signing of Maven artifacts and the protected environment of the earlier procedure (#31, #113) were removed by #268; Maven Central is a future, separate decision. The tag, the asset names and the pin contract a consumer relies on did not change.
- **Reproducible and verifiable:** artifacts are built in CI from the release commit with pinned toolchains (the Go version is single-sourced in `go.mod`), the Go binary with `-trimpath` and no embedded build id, archives without timestamps; binaries and the archive carry SHA-256 checksums. Build provenance, signed attestations and an SBOM are goals, not implemented and not claimed.
- **Required release checks:** `./gradlew build` green including the contract suite against the sidecar and the race tests; the architecture rules; the public-API classification rule of B (and, from 1.0, binary compatibility); reproducibility of the sidecar and the pinned archive; the external-consumer acceptance (#32) from the staged artifacts and the pinned distribution, with no Go installed; checksums and version coherence verified; release notes listing breaking changes. *Amended:* the release body is Release Please's and no longer carries a per-platform table; which platforms CI exercises is stated in [RELEASING.md](../RELEASING.md) and recorded in the pin manifest (`platforms.exercised-by-ci`). The publication no longer downloads and byte-compares the uploaded assets: GitHub's successful upload is accepted, and a consumer verifies the archive by `SHA256SUMS` and its pinned SHA-256. Every check is executable and the same for a pre-release and a stable version. *Amended with the removal of the release-gate registry:* an earlier text kept a registry of pending gates (`pending-gates.properties`) and a per-version waiver file (`accepted-gates.properties`) so that a pre-release could accept a gate that could not yet be checked. They are gone. What is not yet verified is stated where the evidence lives (the fidelity catalogue, the ADR implementation statuses, the release notes) and does not block a release; the owner decides when to release. The minimum usable first public release below remains a condition and is verified by the consumer acceptance.
- **Supported-platform policy:** a platform is supported only if its artifact is built and its smoke test runs in CI; one that is built but not exercised is labelled experimental in the release notes; one with no artifact fails explicitly (C).
- **Minimum usable first public release (an alpha):** an unmodified Kafka client, in a project that has only the distributed artifacts (including the one declared native sidecar dependency of C), completes a deterministic scenario against the packaged backend, and the result is reported through the JUnit adapter with the right outcome. That is the first vertical slice (#38) made consumable and is accepted from the staged artifacts (#32).

### F. Pinned consumption without Maven Central (#122)

A consumer's CI (the first being a downstream project's Go and Node tests) must obtain KESTREL **by a version and a checksum, with the same bytes on every run, without building KESTREL, without a Go toolchain and without waiting for a public release**. The sidecar comes from the per-platform artifact, and a JRE at the declared minimum (`kestrel.javaRelease`, today 17) is a stated prerequisite of the consuming job. This is a distribution decision only: a pin is **not a release**. It creates no tag, no GitHub Release and no Central deployment, and the release checks still apply unchanged to any public release.

| Criterion | 1. Private Maven repository (for example GitHub Packages) | 2. Checksummed archive of the staged repository (a private pre-release asset or a CI artifact) | 3. Pinned container image with host, sidecar and a JRE |
| --- | --- | --- | --- |
| Authentication in the consumer's CI | A token with read access to packages on every resolution, held by the consuming repository; for GitHub Packages, a package is shared with a consuming repository by granting it access, which is an **account configuration the repository cannot do for itself and that has not been verified here** | Whatever fetches the file: none for a file committed or cached by the consumer, a repository token for a private release asset or an Actions artifact (an artifact download needs a token and expires) | Registry login on every pull |
| Supply-chain integrity | The repository's own checksums, plus the consumer's dependency verification (Gradle) if it opts in; provenance is what the publisher attaches | One SHA-256 over the whole archive pinned by the consumer, a manifest inside it with the checksum of every file, the source revision and the platforms, and the launcher's own check of the executable; the pin **is** the checksum, so a changed byte fails before anything is read | An image digest pins the bytes; provenance needs attestation tooling that does not exist here |
| Moving a pin | Change a version in the consumer's build; the repository holds all versions; best for many consumers and frequent bumps | Change a version and a checksum together (two lines, reviewed as one); each pin is a file somebody must keep | Change a digest; heavy to inspect and to diff |
| Cost | A publishing step with a credential outside the protected release workflow: needs the maintainer's explicit approval, and storage and access policy to administer | Nothing to host; storage is the consumer's cache or a private release | A registry, an image build and a base-image upkeep burden |
| Conflict with the Central route | None in the artifacts (same coordinates and jars), but a second publishing path to keep from drifting | None: the same staged repository `verifyDistribution` checks, packed as it is | Different shape: no Maven artifacts for a JVM consumer, and it carries a host that is not a published artifact (`kestrel-host`, ADR-0017) |
| Needs a JRE in the consumer | Yes | Yes | No (it ships one) |

**Decision.**

- **Implemented (#118, and the route of any consumer until a private repository exists): option 2.** `:kestrel-dist:pinnedArchive` packs the repository that `verifyDistribution` verified, with a manifest recording the version, the **source revision**, the Java minimum, the platforms packaged, the platforms the CI exercises (only `linux-amd64`) and the SHA-256 of every file (an earlier manifest also listed the pending release gates; that key left with the registry and no consumer read it). The consumer holds `version` and the archive's SHA-256, and `kestrel-consumer-acceptance/pin/kestrel-pin.sh` verifies the archive against it, checks that the archive cannot write outside its destination, a Java at the minimum, that every file is what the manifest lists and that nothing else is there, and that the sidecar of the consumer's platform is present, and only then unpacks the repository a build resolves KESTREL from. Every one of those is a failure with a reason before a scenario can run. A pin needs a fixed version (`-Pkestrel.version=<version>` on the command line; a SNAPSHOT is refused unless the consumer says so), because a SNAPSHOT is republished under new timestamps; and a clean tree, because the revision must describe the artifacts.
- **Option 1, a private Maven repository, is deferred (revised by the review of 2026-11-19 for GitHub Free).** The pin archive already holds a complete staged Maven repository and its consumption is verified, so nothing is gained now, and GitHub Packages on the Free plan has a small storage and monthly transfer allowance (500 MB, shared with Actions artifacts). It is reconsidered when the quota or the update procedure becomes a problem. If it is ever built, it must first be proven that the consuming repository can authenticate and resolve the four artifacts; it publishes the very artifacts the archive holds (same coordinates, same jars); and it needs the maintainer's approval, because nothing publishes anywhere without it.
- **Where pin archives are stored: GitHub Release assets in a separate private repository.** Permanent, versioned, addressed by version and the recorded SHA-256, and not subject to the Actions-artifact retention (default 90 days) or the package storage allowance. Not committed binaries. A consumer downloads the asset with an authorised credential (the default `GITHUB_TOKEN` of one repository does not grant access to a different private repository) and verifies the checksum with `kestrel-pin.sh`. Building the storage and the upload needs its own approval.
- **Publishing a pin stays separate from the public release pipeline.** It is a manually authorised command or workflow that uploads to the private archive repository, preserves the release checks, creates no KESTREL release, tag or Central deployment, and **does not depend on paid features**: on GitHub Free, private repositories have no deployment environments with required reviewers or secrets and no protected branches or required reviews, so the pin-publishing step cannot rely on them (the release workflow is unaffected by this ADR).
- **Not chosen: option 3.** It solves a problem a JVM host launching a packaged sidecar does not have, and the host it would carry is not a published artifact. It is reconsidered when `kestrel-host` is published and a consumer cannot supply a JRE.

**How a pin is produced from a commit without the release workflow publishing anything public.** Locally or in an ordinary CI job on the commit: `./gradlew :kestrel-dist:verifyDistribution :kestrel-dist:pinnedArchive -Pkestrel.version=<fixed version>`. The release workflow builds the same archive (`:kestrel-dist:releaseAssets`) and attaches it to the GitHub Release (E); a development pin never goes through it. The procedure is `docs/development/pinned-consumption.md`.

**What a pin does not claim.** No platform other than `linux-amd64` is supported by it (the others are packaged, checksummed and experimental, ADR-0008 C and E); that the Windows sidecar has run on one machine is observation, recorded as evidence in the findings of #118 and not as support. A pin is not signed and carries no attestation; provenance is the recorded source revision and the checksums, which prove consistency and not authorship.

## Alternatives considered

| Alternative | Why not chosen |
| --- | --- |
| One published artifact per internal Gradle module | Makes the internal structure a public contract and multiplies versions; consumers would pick up `domain`, `application` and `bootstrap` separately. |
| One fat artifact with everything, JUnit and gRPC included | Forces JUnit and gRPC onto every consumer and ends the transport-free core; no way to supply a different backend cleanly. |
| gRPC adapter inside `kestrel-core` | Simpler to publish, but couples the core artifact to transport and protobuf, which ADR-0001 keeps out of it. |
| JUnit only, no programmatic API | Locks scenarios to one test framework and to a JVM test class; the CLI and other harnesses would need a second engine. |
| Download the binary at first use as the primary route | A second trust path and a network dependency at test time. Kept as a possible fallback. |
| Docker as the local backend | Not available everywhere, slow to start, unnecessary for a single binary; not "no Docker". |
| Independent versions for sidecar and Java | Faster to release separately, but until contract tests show wider compatibility it only moves failures to runtime; coordinated versions make a mismatch impossible by construction. |
| Skip as the JUnit default for `Unsupported` and `Inapplicable` | Convenient, and exactly how an unproven recovery goes unnoticed. The stricter default costs one configuration line for suites that want otherwise. |

## Consequences

- **ADR-0002** gains its distribution decision: the sidecar ships as versioned platform artifacts and is launched by a launcher in the backend artifact. The Java core, Go sidecar and gRPC decisions are unchanged.
- **ADR-0010** names this ADR for the four versions, and its handshake is extended in meaning, not in schema: the launcher (not the adapter) compares the release the backend reports. Process lifecycle, port allocation and health checking, which ADR-0010 left to #30 and #31, are decided here and implemented under #31 and #36.
- **#31** (publishing infrastructure) and **#32** (external-consumer acceptance) implemented B, C and E; **#33** supplies the variant evidence the result carries.
- **Implementation choices of #31.** `version.txt` is the single version (the Go sidecar is stamped with it and reports it with `--version`); the artifacts are `kestrel-dist/kestrel-core`, `kestrel-backend-kfake`, `kestrel-backend-kfake-sidecar` (merged jars, the gRPC adapter with the embedded checksums, and one classified jar per platform) and `kestrel-junit5` (the merged JUnit adapter, depending on `kestrel-core` and `junit-jupiter-api` and on no backend), with plain Maven publications and no Gradle Module Metadata, matching the alpha contract of C (the consumer declares the platform artifact). `kestrel-scenarios` does not exist, so it is not published.

## Open questions

- **Names and namespace.** Whether the artifact names are final; whether `studio.goodlabs` can be verified on Maven Central (a future decision, E); whether a BOM is needed.
- **Assembling `kestrel-core`.** Merged jar or a few published modules with an `internal` marker; how its jar keeps ArchUnit's guarantees visible.
- **Domain defaults vs the adapter.** Resolved: `SuitePolicy.failsBuild(outcome)` fails `Inapplicable`, agreeing with the JUnit default.
- **Native binaries.** Code signing and notarization for macOS and Windows (an unsigned binary can be quarantined); whether `darwin-amd64` and `linux-arm64` are exercised in CI or published as experimental; binary size and whether to ship an all-platforms convenience artifact.
- **Platform selection tooling.** Whether the beta publishes Gradle Module Metadata attributes only, or also a Gradle plugin; and the equivalent for Maven consumers (a documented profile).
- **Java baseline.** 17 now (ADR-0002); when a consumer needs 21 for the extension.
- **The scenario catalog.** What is versioned with the core and what can release independently; how a scenario declares the minimum core it needs.
- **Provenance tooling.** Which attestation and SBOM tooling the release checks require, and from which release.
- **CLI.** Scenario syntax and how a non-JVM workload supplies the "application under test" (deferred with the CLI).

### Resolved

- **Orphan prevention.** How a locally launched sidecar learns that its owning JVM died, portably: a heartbeat from the launcher, watching its standard input, or an operating-system parent or job object. It must not be inferred from a lost control connection (see C). Answer: the sidecar watches its standard input for end of file, enabled only by a launcher flag ([ADR-0014](0014-cluster-handle.md) D); ADR-0014 is Accepted and implements it (`--exit-on-stdin-eof`, bounded by `--shutdown-grace`, proven by killing the owning JVM). A JVM that is hung but alive does not close the pipe, which is a stated limit.
