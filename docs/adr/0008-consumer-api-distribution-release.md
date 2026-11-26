# ADR-0008: Consumer API, distribution and release strategy

**Status:** Accepted (#30). It states architectural contracts, not method signatures. It preserves ADR-0001 (dependency rule), ADR-0002 (Java core, Go sidecar), ADR-0004 (capability negotiation, no silent pass), ADR-0006 (observation) and ADR-0007 (Kafka compatibility), and refines ADR-0002 and ADR-0010 where it must (see "Consequences"). Artifact names, platforms and policies marked *proposed* are recommendations that the implementation has not yet confirmed.

**Implementation:** Partial. The distribution is implemented (#31): the four published artifacts are assembled, `verifyDistribution` checks them against a local staging repository, and the release workflow and its gates exist. The launcher and a public cluster handle are implemented and accepted from the staged artifacts by a separate consumer project ([ADR-0014](0014-cluster-handle.md), #97). The JUnit 5 adapter (`kestrel-adapters/junit5`, #99) is implemented as a module: `@Kestrel` and the `Scenarios` parameter, one registry per test run owned by the extension, and the outcome table above as one pure function (`OutcomeMapping`) pinned by tests for every outcome under every policy and run through the JUnit engine, where an `Unsupported` scenario is `ABORTED` only by explicit policy and `Invalid` never. It is published as `kestrel-junit5`, and `kestrel-consumer-acceptance` runs a deterministic scenario through it from the staged artifacts (an unmodified Kafka client, the packaged sidecar, no Go): the pass, a client that does not recover, an unsupported scenario that fails and one that is explicitly aborted. The first-alpha criterion (E) is accepted from the staged artifacts by `kestrel-consumer-acceptance` (#32): besides the pass and the failure paths above, a missing executable, an absent sidecar and a tampered cached executable are failures or are repaired and never a pass, four scenarios run at once on one registry, the build checks that the default cache came from the artifact and that nothing but the cache is left behind, and no class needs a newer Java than the declared minimum. Only `linux-amd64` is exercised by CI. Pinned consumption (F, #122) is implemented as option 2, a checksummed archive of the staged repository produced by `:kestrel-dist:pinnedArchive` and consumed by `kestrel-consumer-acceptance/pin/kestrel-pin.sh` by version and SHA-256, and `:kestrel-dist:acceptPinnedConsumption` (part of `verifyDistribution`) runs the scenarios from the verified pin and proves that a corrupted archive, a substituted or missing artifact, a platform the archive does not cover and a missing or too old Java each fail before a scenario can run; a private Maven repository is deferred, and permanent pin archives are to be stored as release assets in a separate private repository (not built; it needs the maintainer's approval). The remote host (`kestrel-host`, ADR-0017, B1) is **not** one of the published artifacts: it has no verification entry in `kestrel-dist`. It travels only in a pin, as a self-contained jar beside the verified repository (`:kestrel-dist:acceptPinnedRemote` runs the Go consumer suite against it), and the pin manifest says `unpublished=kestrel-host-all`. Not implemented: the CLI and scenario file adapters. No mandatory release gate is pending; `real-kafka-conformance` (#26) is waivable by a pre-release. Nothing is published or released. The rule that a public type never exposes an internal or generated type is enforced (#77): `PublicApiBoundary` checks every accessible class of the designated public packages (the domain, `application.port`, `bootstrap` and the two adapters' own packages) for types of `..internal..`, `..wire..` and `..application.service..` packages in fields, constructors, methods (return, parameters, thrown types), supertypes, the bounds of declared type parameters, generic arguments and inherited members (a class that is itself in such a package is implementation and is not selected), with negative tests on deliberately leaking fixtures. The check that a published artifact contains no unclassified package is implemented (#114): `kestrel-dist/package-classification.txt` is the one home of the designated public packages and the implementation packages (an ArchUnit pattern per line, internal wins, no match is unclassified); `PublicApiBoundary` reads it through the architecture tests, `PackageClassificationTest` checks that every package of the production modules that become artifacts is classified, and `:kestrel-dist:verifyPackageClassification` (part of `verifyDistribution`) fails on a package of a published jar that it does not classify, with `verifyPackageClassificationBites` proving that on fixture jars carrying a deliberately unclassified package. Still not built, as follow-ups: an SBOM, build attestation, a binary API compatibility check against the previous release, and a release rehearsal.

## Context

The core, ports, outcomes, compatibility model, control protocol, the kfake sidecar and the scenario runner exist, and an unmodified Kafka producer already passes a scenario against the sidecar (#38). Nothing yet says how a developer consumes this, which artifacts are public, how the Go backend reaches a user machine, or how releases are versioned. Those choices are cheap now and expensive once interfaces and artifact names are in use. Today a consumer would have to wire `bootstrap`, the gRPC adapter, a hand-started sidecar and a `WorkloadDriver` themselves; the contract suite launches the sidecar through a system property that only Gradle sets.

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
3. **A CLI and declarative scenarios** are a *future* driving adapter for non-JVM applications and external harnesses. The scenario syntax is deliberately not chosen here; the CLI is expected to run the same catalog and print the same outcome table.

#### The consumer workflow

This workflow is the **scenario-runner mode**: the engine runs the steps and invokes a caller-supplied `WorkloadDriver`. A test that manages its own system under test (its own process, stimuli and assertions) uses the **externally orchestrated mode** instead: `OpenCluster` and `ClusterHandle`, which run no steps and classify no outcome ([ADR-0014](0014-cluster-handle.md); both modes in [ARCHITECTURE.md](../ARCHITECTURE.md#customer-testing-model)). Neither replaces the other.

| A developer needs to | How, as a contract |
| --- | --- |
| Add KESTREL to a project | Test dependencies on `kestrel-junit5` (which brings `kestrel-core`), `kestrel-backend-kfake` and, optionally, `kestrel-scenarios`, **plus the native sidecar artifact for the platform** (one declared dependency in the alpha, none once platform selection exists; see C). No Go, no Docker, no simulator installed by hand. |
| Select a backend | By name through configuration (`BackendProvider`, discovered in the composition root, never in the core), by default the packaged kfake backend. Selecting another is one setting; a scenario never names a backend. |
| Create and configure a scenario | Take one from the catalog (`kestrel-scenarios`) or build one with the domain types (steps, assertions, `ScenarioCompatibility`, variants), and give it a `ClusterSpecification` (brokers, topics, Kafka target). |
| Obtain the Kafka bootstrap address | The workload receives the session `BootstrapEndpoints` (as `WorkloadDriver.run` already does). The extension may also inject them into the test. The address is valid only for that session. |
| Start and stop the application under test | *Scenario-runner mode.* The workload is a `WorkloadDriver`, a caller-supplied adapter that may drive an in-process client or coordinate an external system; KESTREL starts that adapter, never the system itself: the engine starts it once the first `WaitFor` is armed, bounds it with the scenario deadline, and interrupts it when the run ends (ADR-0012). The developer never starts the cluster or races it. |
| Install faults and wait for observations | Declaratively, as steps (`Inject`, `WaitFor`, `Mutate`). The engine arms rules ahead of the traffic and never sits in the request path (ADR-0003). A developer does not call `faults().arm` directly. |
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
| `Inapplicable` | Test **fails** | `InapplicablePolicy.INAPPLICABLE_IS_SKIP`: **aborted** | The variant does not apply to this Kafka target. Failing by default is deliberate: an unexecuted scenario is an unproven recovery. (The domain default of `SuitePolicy.failsBuild(outcome)` is skip for inapplicable, and it stays: the two defaults sit at different boundaries (a domain method asked without a policy, and an integration that must not hide an unexecuted scenario), so the JUnit adapter deliberately enforces the stricter one and documents the difference. An open question asks whether to align them later.) |
| `Invalid` | Test **fails** | **none** | A scenario or its workload is mis-defined, including a violated runtime premise. Never skippable. |
| `InfrastructureError` | Test **fails** with an infrastructure exception type | none | The backend, its process, transport or observation failed. The cause is attached, and the exception type tells it from an assertion failure. Never converted to `Unsupported`. |
| `Cancelled` | Test **fails** with a cancellation exception type | none | User or harness cancellation. A cancelled run verified nothing, so it is not a pass and not an abort. A JUnit-level timeout or shutdown is reported by JUnit itself. |

JUnit Platform has three execution statuses (successful, aborted, failed), so "fails" above means a `FAILED` execution, and the infrastructure and cancellation outcomes use exception types of their own so a report can tell them from assertion failures; the names are not decided here. There are two reporting layers and a policy touches only one of them: the **KESTREL outcome** (in the `ScenarioResult` and anything built from it) stays `Unsupported` or `Inapplicable` whatever the policy says, and the policy only decides whether the **JUnit execution status** is `ABORTED` or `FAILED` (ADR-0004: a policy changes whether the build fails, never the outcome). A policy is explicit configuration (an annotation attribute or a system property, set where the suite is configured), never inferred from the environment and never defaulted per backend. The adapter must not catch an exception thrown by the core and report it as aborted.

### B. Public artifact boundaries

Artifacts are a small public surface, not one per internal Gradle module. Internal modules keep the Clean Architecture boundaries and the `studio.goodlabs.kafka.kestrel` namespace; ArchUnit keeps checking them where they are, not where they are published.

| Artifact (*proposed names*) | Contains | Why separate |
| --- | --- | --- |
| `kestrel-core` | domain, application (ports, services, runner), composition root, the compatibility registry adapter | Pure Java, **no gRPC**: usable with any backend, and the core stays free of transport dependencies as today. |
| `kestrel-junit5` | the JUnit 5 extension | JUnit is optional and never a dependency of the core (ADR-0002). |
| `kestrel-backend-kfake` | the gRPC adapter, the sidecar launcher, and the embedded checksums of the binaries | Everything transport-specific, and everything about running the Go process, is here. Replacing the backend replaces this artifact. |
| `kestrel-backend-kfake-sidecar` (classified per platform) | the native executable | See C. |
| `kestrel-scenarios` | the scenario catalog | Versioned with the core, but a catalog can grow without touching it. |
| `kestrel-bom` *(open)* | version alignment | Only if coordinated versioning is not enough for consumers. |

`kestrel-core` is **assembled** from several source modules into one published jar, so internal boundaries are not exposed as artifact boundaries (alternatives below). The gRPC adapter lives in the backend artifact because it is the kfake backend's client, and that is what keeps `kestrel-core` transport-free for a future in-process Java backend.

**What is stable public API, and what is internal.** *Public:* the domain types a scenario and its outcome are made of (`Scenario`, steps, assertions, `ScenarioOutcome` and `ScenarioResult`, capability, compatibility and outcome types), the inbound ports (`ExecuteScenario`), the outbound ports a *backend author* implements and a *workload author* supplies (`ClusterBackend`, `ClusterSession`, `BackendProvider`, `WorkloadDriver`, and the ports they hand out), the JUnit extension's annotations and configuration, and the launcher's options. *Internal:* everything in a package named `internal`, generated wire types (`..wire..`), service implementations and the runner's internals, the composition wiring, the Go sidecar's packages, and the control-protocol schema as a Java API (the protocol itself is versioned separately, see D).

It is enforced, not documented: an ArchUnit rule fails the build if a public type exposes an internal or generated type in its signature, or if a published artifact contains a package that is not classified; and the sealed hierarchies that consumers switch over (outcomes, steps, rule actions) are treated as public contracts, so **adding a variant is a breaking change** after 1.0 (a consumer's exhaustive handling must be told). Before 1.0 there is no compatibility promise, but every breaking change is listed in the release notes. At 1.0 a binary-compatibility checker (for example japicmp or Revapi) joins the release gates for the public packages.

### C. Distribution of the Go backend

**Goal experience:** no local Go compiler, no manually installed simulator and no Docker for the local kfake backend. The framework manages startup, port allocation, health checking, shutdown and cleanup. Binaries are versioned, platform-specific artifacts. A configurable executable path exists for development and restricted environments. An unsupported OS or architecture fails explicitly.

| Option | Verdict |
| --- | --- |
| **Platform-classified Maven artifacts** (`kestrel-backend-kfake-sidecar:<version>:linux-amd64` and so on), one resolved by the consumer build | **Recommended.** It reuses what Maven and Gradle already do (the project itself fetches `protoc` this way), is cacheable and mirror-friendly, works in restricted networks that already allow a Maven mirror, and is verifiable through Maven Central signatures. |
| All executables bundled as resources inside one jar | Simple to consume, but the sidecar is ~28 MB per platform, so five platforms is over 100 MB in every consumer. Acceptable only as a convenience "all platforms" artifact. |
| Download from GitHub Releases on first use | Needs network at test time, a cache, and proxy and offline handling; adds a second trust path. A later fallback at most. |
| Build from source on the user machine | Requires Go 1.26 and a C compiler for the race tests. The opposite of the goal. |
| Docker image | Heavy, not available in many CI and developer setups, and unnecessary for a single static binary. Remains the likely route for the *real Kafka* reference of conformance (ADR-0009), not for kfake. |

**Initial solution (proposed):** classified Maven artifacts for a small, explicit platform list (`linux-amd64`, `linux-arm64`, `darwin-arm64`, `darwin-amd64`, `windows-amd64`). No custom installer or distribution service.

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
| **KESTREL release** | the Java artifacts, the scenario catalog and the sidecar, released together | SemVer, in artifact versions and in the sidecar `Negotiate` reply |
| **Backend / control-protocol version** | which messages and semantics the Java adapter and a backend speak | negotiated per connection (ADR-0010), currently 1 |
| **Kafka release compatibility** | what Kafka behavior a cluster presents and a scenario requires | `KafkaTarget`, profiles and requirements (ADR-0007) |
| **Client library version** | which Kafka client the workload runs | the workload `ClientProfile` (ADR-0007) |

Capabilities (ADR-0004) are a fifth, independent axis: what a backend can do under that protocol, negotiated at preflight and runtime. Neither the KESTREL release nor the protocol version implies a capability, and Kafka compatibility never goes inside a capability id.

**Policy (proposed):**

- **Coordinated versioning.** The Java components, the scenario catalog and the sidecar share one KESTREL release number, released together. SemVer, with pre-1.0 free to change quickly: a minor release may break, and every break is in the release notes. **How this is applied to the Java API before 1.0 (decided at the G2 review of 2026-11-19, #132):** keep an existing method and add a separately named one beside it, add methods to existing interfaces as `default` methods that throw `CapabilityMissing`, add a successor type rather than changing a record, and list as pre-1.0 breaks the addition of a record component, the addition of a case to a sealed hierarchy and the removal of a public type. The rules are in [ADR-0014](0014-cluster-handle.md), amendment P6; this refines the policy and changes no rule of it.
- **Explicit negotiation.** The control-protocol version is negotiated before anything else (as implemented); an incompatible backend is rejected before any scenario runs, naming both ranges.
- **Matching releases required until proven wider, for the bundled kfake backend.** The existing handshake has no separate KESTREL-release field and none is added: `NegotiateResponse` carries `backend_name` and `backend_version`. For the **bundled production kfake backend**, `backend_version` *is* the coordinated KESTREL release (the release build stamps it into the executable; the `0.1.0-dev` default is a development value, and a release gate checks the stamp). The launcher requires, for a backend named as the kfake backend, `backend_version` to equal the framework release. The packaged sidecar matches by construction; an external kfake executable of another release is refused unless the developer opts in explicitly. This is relaxed only when contract tests demonstrate a wider compatible range, and then the range is a stated rule, not an assumption.
- **Other backends are not forced onto KESTREL numbering.** A future or third-party backend has its own implementation version in `backend_version`, which need not equal any KESTREL release. Its compatibility is governed by the control protocol it speaks (negotiated), the capabilities it advertises and proves (ADR-0004) and an explicit compatibility policy of its adapter, never by comparing its version number with the framework.
- **No decision on a version string.** Where compatibility depends on behavior, it is a capability or a compatibility fact, not a comparison of release numbers.

### E. Release policy

| Stage | Version form (*proposed*) | Purpose and guarantee |
| --- | --- | --- |
| Snapshot | `x.y.z-SNAPSHOT` | Built from `main` for early adopters and for #32's smoke tests; no guarantee. |
| Alpha | `x.y.z-alpha.n` | Public, first consumable, API and artifact names may change. |
| Beta | `x.y.z-beta.n` | Shape settled, fixes only, public API changes need a reason. |
| Stable | `x.y.z` (1.0 first) | SemVer promises for the public API of B; binary-compatibility gate on. |

- **Java:** Maven Central. **Source tags, native binaries, checksums and release notes:** GitHub Releases, published (which creates the tag) only after Central reports the deployment PUBLISHED, never at its validation (#113).
- **Reproducible and verifiable:** artifacts are built in CI from a tag with pinned toolchains (the Go version is already single-sourced in `go.mod`), the Go binary with `-trimpath` and no embedded build id, archives without timestamps; Java artifacts are signed; binaries carry SHA-256 checksums and, where practical, build provenance and signed attestations, and an SBOM is published. These are goals checked by a gate, not claims.
- **Required release gates:** `./gradlew build` green including the contract suite against the sidecar and the race tests; the architecture rules; the public-API classification rule of B (and, from 1.0, binary compatibility); reproducibility check of the sidecar; an **external-consumer smoke test** (#32) that consumes the *published* artifacts from a clean project with no Go installed; checksums verified; release notes listing breaking changes and, for each platform, whether it was exercised in CI.
- **Supported-platform policy:** a platform is supported only if its artifact is built and its smoke test runs in CI; one that is built but not exercised is labelled experimental in the release notes; one with no artifact fails explicitly (C).
- **Minimum usable first public release (an alpha):** an unmodified Kafka client, in a project that has only the published artifacts (including the one declared native sidecar dependency of C), completes a deterministic scenario against the packaged backend, and the result is reported through the JUnit adapter with the right outcome. That is today's first vertical slice (#38) made consumable: it needs the packaged sidecar, the launcher, the programmatic API and the JUnit adapter, and nothing else.

### F. Pinned consumption without Maven Central (#122)

A consumer's CI (ORKA's Go and Node tests are the first) must obtain KESTREL **by a version and a checksum, with the same bytes on every run, without building KESTREL, without a Go toolchain and without waiting for a public release**. The sidecar comes from the per-platform artifact, and a JRE at the declared minimum (`kestrel.javaRelease`, today 17) is a stated prerequisite of the consuming job. This is a distribution decision only: a pin is **not a release**. It creates no tag, no GitHub Release and no Central deployment, and every release gate (`pending-gates.properties`, today the waivable `real-kafka-conformance`, #26) still applies unchanged to any public release.

| Criterion | 1. Private Maven repository (for example GitHub Packages) | 2. Checksummed archive of the staged repository (a private pre-release asset or a CI artifact) | 3. Pinned container image with host, sidecar and a JRE |
| --- | --- | --- | --- |
| Authentication in the consumer's CI | A token with read access to packages on every resolution, held by the consuming repository; for GitHub Packages, a package is shared with a consuming repository by granting it access, which is an **account configuration the repository cannot do for itself and that has not been verified here** | Whatever fetches the file: none for a file committed or cached by the consumer, a repository token for a private release asset or an Actions artifact (an artifact download needs a token and expires) | Registry login on every pull |
| Supply-chain integrity | The repository's own checksums, plus the consumer's dependency verification (Gradle) if it opts in; provenance is what the publisher attaches | One SHA-256 over the whole archive pinned by the consumer, a manifest inside it with the checksum of every file, the source revision and the platforms, and the launcher's own check of the executable; the pin **is** the checksum, so a changed byte fails before anything is read | An image digest pins the bytes; provenance needs attestation tooling that does not exist here |
| Moving a pin | Change a version in the consumer's build; the repository holds all versions; best for many consumers and frequent bumps | Change a version and a checksum together (two lines, reviewed as one); each pin is a file somebody must keep | Change a digest; heavy to inspect and to diff |
| Cost | A publishing step with a credential outside the protected release workflow: needs the maintainer's explicit approval, and storage and access policy to administer | Nothing to host; storage is the consumer's cache or a private release | A registry, an image build and a base-image upkeep burden |
| Conflict with the Central route | None in the artifacts (same coordinates and jars), but a second publishing path to keep from drifting | None: the same staged repository `verifyDistribution` checks, packed as it is | Different shape: no Maven artifacts for a JVM consumer, and it carries a host that does not exist yet (#54, ADR-0017 proposes `kestrel-host`) |
| Needs a JRE in the consumer | Yes | Yes | No (it ships one) |

**Decision.**

- **Implemented now (the spike, #118, and any consumer until a private repository exists): option 2.** `:kestrel-dist:pinnedArchive` packs the repository that `verifyDistribution` verified, with a manifest recording the version, the **source revision**, the Java minimum, the platforms packaged, the platforms the CI exercises (only `linux-amd64`), the pending gates and the SHA-256 of every file. The consumer holds `version` and the archive's SHA-256, and `kestrel-consumer-acceptance/pin/kestrel-pin.sh` verifies the archive against it, checks that the archive cannot write outside its destination, a Java at the minimum, that every file is what the manifest lists and that nothing else is there, and that the sidecar of the consumer's platform is present, and only then unpacks the repository a build resolves KESTREL from. Every one of those is a failure with a reason before a scenario can run. A pin needs a fixed version (`-Pkestrel.version=<version>` on the command line; a SNAPSHOT is refused unless the consumer says so), because a SNAPSHOT is republished under new timestamps; and a clean tree, because the revision must describe the artifacts.
- **Option 1, a private Maven repository, is deferred (revised by the review of 2026-11-19 for GitHub Free).** The pin archive already holds a complete staged Maven repository and its consumption is verified, so nothing is gained now, and GitHub Packages on the Free plan has a small storage and monthly transfer allowance (500 MB, shared with Actions artifacts). It is reconsidered when the quota or the update procedure becomes a problem. If it is ever built, it must first be proven that the consuming repository can authenticate and resolve the four artifacts; it publishes the very artifacts the archive holds (same coordinates, same jars); and it needs the maintainer's approval, because nothing publishes anywhere without it.
- **Where pin archives are stored: GitHub Release assets in a separate private repository.** Permanent, versioned, addressed by version and the recorded SHA-256, and not subject to the Actions-artifact retention (default 90 days) or the package storage allowance. Not committed binaries. A consumer downloads the asset with an authorised credential (the default `GITHUB_TOKEN` of one repository does not grant access to a different private repository) and verifies the checksum with `kestrel-pin.sh`. Building the storage and the upload needs its own approval.
- **Publishing a pin stays separate from the public release pipeline.** It is a manually authorised command or workflow that uploads to the private archive repository, preserves the release gates, creates no KESTREL release, tag or Central deployment, and **does not depend on paid features**: on GitHub Free, private repositories have no deployment environments with required reviewers or secrets and no protected branches or required reviews, so the pin-publishing step cannot rely on them (the protected `release` environment of `release.yml` is unaffected by this ADR).
- **Not chosen: option 3.** It solves a problem a JVM host launching a packaged sidecar does not have, and the host it would carry is not built. It is reconsidered when `kestrel-host` exists (#54) and a consumer cannot supply a JRE.

**How a pin is produced from a commit without the release workflow publishing anything public.** Locally or in an ordinary CI job on the commit: `./gradlew :kestrel-dist:verifyDistribution :kestrel-dist:pinnedArchive -Pkestrel.version=<fixed version>`. The existing `release.yml` dry run is not reused and is not changed: it builds the same staged repository but uploads nothing a consumer could fetch, and making it keep the archive as an Actions artifact would be a new publishing step outside the protected workflow, which needs the maintainer's approval. The procedure is `docs/development/pinned-consumption.md`.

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
- **ADR-0010** names this ADR for the four versions, and its handshake is extended in meaning, not in schema: the launcher (not the adapter) compares the release the backend reports. Process lifecycle, port allocation and health checking, which ADR-0010 left to #30 and #31, are decided here and implemented under #31/#36.
- **#31** (publishing infrastructure) and **#32** (external-consumer acceptance) implement B, C and E; **#33** supplies the variant evidence the result carries.
- The existing `kestrel-adapters/junit5`, `cli` and `scenario-yaml` placeholders stay placeholders; no module is added or renamed by this ADR.
- No production code changes, and nothing is published.

### Implementation (#31)

The publishing infrastructure follows this ADR, and chooses where it left a choice: `kestrel.version` in `gradle.properties` is the single version (the Go sidecar is stamped with it and reports it with `--version`); the three artifacts exist as `kestrel-dist/kestrel-core`, `kestrel-backend-kfake` and `kestrel-backend-kfake-sidecar` (the merged jars, the gRPC adapter with the embedded checksums, and one classified jar per platform), with plain Maven publications and no Gradle Module Metadata, matching the alpha contract of C (the consumer declares the platform artifact). `kestrel-junit5` is the fourth artifact (the merged JUnit adapter, depending on `kestrel-core` and `junit-jupiter-api` and on no backend); `kestrel-scenarios` does not exist, so it is not published. The procedure, the gates and the recovery from a partial publication are in [RELEASING.md](../RELEASING.md). Release gates that cannot be checked yet are recorded in `kestrel-dist/pending-gates.properties`. The gates that are the minimum contract of any public release (the launcher and API, the JUnit adapter, the packaged smoke test and the external-consumer acceptance; all are met) are **mandatory and can never be accepted**, so no public release, a first alpha included, can be published before they exist; the others (real-Kafka conformance) a pre-release may accept explicitly, and a stable release none.

### Amendment: release automation (#268)

The release mechanism of E changes; its policy does not (stages, gates, platform labelling). Release Please now maintains the release PR, `version.txt` (not `gradle.properties`) is the single version and a development build is `<version.txt>-SNAPSHOT`, and merging the release PR is the only human authorization: a workflow builds and verifies the exact release commit, uploads to a draft GitHub Release and publishes it, which creates the tag. **GitHub Releases are the sole destination**: the Maven Central publication, the signing of Maven artifacts, the Central handoff, the preparation record and the protected environment of #31 and #113 are removed, and the Java artifacts reach a consumer in the pinned distribution archive of F, attached to the release. This supersedes the "Java: Maven Central" and "Java artifacts are signed" clauses of E for now; Maven Central is a future, separate decision. The tag, the asset names and the pin contract that a consumer relies on are unchanged. The accepted pending gates of a pre-release are listed per version in `kestrel-dist/accepted-gates.properties`. See [RELEASING.md](../RELEASING.md).

## Open questions

- **Names and namespace.** Whether the proposed artifact names are final; whether `studio.goodlabs` can be verified on Maven Central; whether a BOM is needed.
- **Assembling `kestrel-core`.** Merged jar or a few published modules with an `internal` marker; how its jar keeps ArchUnit's guarantees visible.
- **Domain defaults vs the adapter.** Should `SuitePolicy.failsBuild(outcome)` (no policy given) treat `Inapplicable` as failing, so the domain and JUnit defaults agree?
- **Native binaries.** Code signing and notarization for macOS and Windows (an unsigned binary can be quarantined); whether `darwin-amd64` and `linux-arm64` are exercised in CI or published as experimental; binary size and whether to ship an all-platforms convenience artifact.
- **Platform selection tooling.** Whether the beta publishes Gradle Module Metadata attributes only, or also a Gradle plugin; and the equivalent for Maven consumers (a documented profile).
- **Java baseline.** 17 now (ADR-0002); when a consumer needs 21 for the extension.
- **The scenario catalog.** What is versioned with the core and what can release independently; how a scenario declares the minimum core it needs.
- **Provenance tooling.** Which attestation and SBOM tooling the release gates require, and from which release.
- **CLI.** Scenario syntax and how a non-JVM workload supplies the "application under test" (deferred with the CLI).

### Resolved

- **Orphan prevention.** How a locally launched sidecar learns that its owning JVM died, portably: a heartbeat from the launcher, watching its standard input, or an operating-system parent or job object. It must not be inferred from a lost control connection (see C). Answer: the sidecar watches its standard input for end of file, enabled only by a launcher flag ([ADR-0014](0014-cluster-handle.md) D); ADR-0014 is Accepted and implements it (`--exit-on-stdin-eof`, bounded by `--shutdown-grace`, proven by killing the owning JVM). A JVM that is hung but alive does not close the pipe, which is a stated limit.
