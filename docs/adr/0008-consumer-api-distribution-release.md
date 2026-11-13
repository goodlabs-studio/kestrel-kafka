# ADR-0008: Consumer API, distribution and release strategy

**Status:** Proposed (#30). It states architectural contracts, not method signatures. It preserves ADR-0001 (dependency rule), ADR-0002 (Java core, Go sidecar), ADR-0004 (capability negotiation, no silent pass), ADR-0006 (observation) and ADR-0007 (Kafka compatibility), and refines ADR-0002 and ADR-0010 where it must (see "Consequences"). Artifact names, platforms and policies marked *proposed* are recommendations for review, not approvals. Nothing here is implemented, published or released.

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

| A developer needs to | How, as a contract |
| --- | --- |
| Add KESTREL to a project | One test dependency on `kestrel-junit5` (which brings `kestrel-core`), one on `kestrel-backend-kfake`, optionally `kestrel-scenarios`. No Go, no Docker, no simulator installed by hand. |
| Select a backend | By name through configuration (`BackendProvider`, discovered in the composition root, never in the core), by default the packaged kfake backend. Selecting another is one setting; a scenario never names a backend. |
| Create and configure a scenario | Take one from the catalog (`kestrel-scenarios`) or build one with the domain types (steps, assertions, `ScenarioCompatibility`, variants), and give it a `ClusterSpecification` (brokers, topics, Kafka target). |
| Obtain the Kafka bootstrap address | The workload receives the session `BootstrapEndpoints` (as `WorkloadDriver.run` already does). The extension may also inject them into the test. The address is valid only for that session. |
| Start and stop the application under test | The application is a `WorkloadDriver`: the engine starts it once the first `WaitFor` is armed, bounds it with the scenario deadline, and interrupts it when the run ends (ADR-0012). The developer never starts the cluster or races it. |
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
| `Unsupported` | Test **fails** | `SuitePolicy.UNSUPPORTED_IS_SKIP`: the test is **aborted** (`TestAbortedException`) | Names the missing capabilities and the stage (preflight or runtime). Aborted is reported distinctly from passed and from skipped by a developer annotation, so it stays visible in summaries. |
| `Inapplicable` | Test **fails** | `InapplicablePolicy.INAPPLICABLE_IS_SKIP`: **aborted** | The variant does not apply to this Kafka target. Failing by default is deliberate: an unexecuted scenario is an unproven recovery. (The domain default of `SuitePolicy.failsBuild(outcome)` is skip for inapplicable; the JUnit adapter chooses the stricter default, and an open question asks whether the domain default should follow.) |
| `Invalid` | Test **fails** | **none** | A scenario or its workload is mis-defined, including a violated runtime premise. Never skippable. |
| `InfrastructureError` | Test **errors** | none | The backend, its process, transport or observation failed. The cause is attached. Never converted to `Unsupported`. |
| `Cancelled` | Test **errors** | none | User or harness cancellation. A cancelled run verified nothing, so it is not a pass and not an abort. A JUnit-level timeout or shutdown is reported by JUnit itself. |

A policy is explicit configuration (an annotation attribute or a system property, set where the suite is configured), never inferred from the environment and never defaulted per backend. A policy changes only whether the build fails, never the reported status (ADR-0004). The adapter must not catch an exception thrown by the core and report it as aborted.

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

**Initial solution (proposed):** classified Maven artifacts for a small, explicit platform list (`linux-amd64`, `linux-arm64`, `darwin-arm64`, `darwin-amd64`, `windows-amd64`), the platform chosen by the launcher from `os.name` and `os.arch` and resolved by the consumer build (a documented dependency declaration; a Gradle helper may follow). No custom installer or distribution service.

**Integrity.** The release records the SHA-256 of each executable; `kestrel-backend-kfake` embeds the list. Before first launch the launcher extracts the executable to a cache directory keyed by version and checksum, verifies the checksum, marks it executable, and launches only the verified file; a mismatch is an error naming both digests, never a launch. The same digests are published in GitHub Releases next to the binaries (E). An external executable path is **not** checksum-pinned (the developer owns it), but it is still subject to the handshake in D.

**Backend lifecycle (the launcher is responsible for):**

- **Start and port allocation.** The sidecar is told to listen on a loopback port it chooses and reports the address it got (it already prints `listening <address>`; this line becomes a documented startup contract). Nothing is bound to a non-loopback interface.
- **Health check.** The process is healthy when `Negotiate` succeeds within a timeout. The launcher reports the process output if it does not.
- **Sharing.** One process serves many sessions (ADR-0002, ADR-0011), so the launcher starts one lazily per test run (per JVM) and sessions provide isolation; it is not restarted per test.
- **Shutdown and cleanup.** Sessions are closed first (each releases its cluster, so no state survives a test). The process is stopped at the end of the run, and, so that a crashed or killed JVM does not leave it running, the sidecar should exit when its control connection is lost. Today it already releases the sessions of a lost connection but keeps running; exiting is new behavior for the implementation (an open question below says how, portably). The cache directory is the only thing left behind, by design.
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

- **Coordinated versioning.** The Java components, the scenario catalog and the sidecar share one KESTREL release number, released together. SemVer, with pre-1.0 free to change quickly: a minor release may break, and every break is in the release notes.
- **Explicit negotiation.** The control-protocol version is negotiated before anything else (as implemented); an incompatible backend is rejected before any scenario runs, naming both ranges.
- **Matching releases required until proven wider.** The launcher requires the backend's reported KESTREL release to equal the framework's. The packaged sidecar always matches by construction; an external executable with a different release is refused unless the developer opts in explicitly. This is relaxed only when contract tests demonstrate a wider compatible range, and then the range is a stated rule, not an assumption.
- **No decision on a version string.** Where compatibility depends on behavior, it is a capability or a compatibility fact, not a comparison of release numbers.

### E. Release policy

| Stage | Version form (*proposed*) | Purpose and guarantee |
| --- | --- | --- |
| Snapshot | `x.y.z-SNAPSHOT` | Built from `main` for early adopters and for #32's smoke tests; no guarantee. |
| Alpha | `x.y.z-alpha.n` | Public, first consumable, API and artifact names may change. |
| Beta | `x.y.z-beta.n` | Shape settled, fixes only, public API changes need a reason. |
| Stable | `x.y.z` (1.0 first) | SemVer promises for the public API of B; binary-compatibility gate on. |

- **Java:** Maven Central. **Source tags, native binaries, checksums and release notes:** GitHub Releases.
- **Reproducible and verifiable:** artifacts are built in CI from a tag with pinned toolchains (the Go version is already single-sourced in `go.mod`), the Go binary with `-trimpath` and no embedded build id, archives without timestamps; Java artifacts are signed; binaries carry SHA-256 checksums and, where practical, build provenance and signed attestations, and an SBOM is published. These are goals checked by a gate, not claims.
- **Required release gates:** `./gradlew build` green including the contract suite against the sidecar and the race tests; the architecture rules; the public-API classification rule of B (and, from 1.0, binary compatibility); reproducibility check of the sidecar; an **external-consumer smoke test** (#32) that consumes the *published* artifacts from a clean project with no Go installed; checksums verified; release notes listing breaking changes and, for each platform, whether it was exercised in CI.
- **Supported-platform policy:** a platform is supported only if its artifact is built and its smoke test runs in CI; one that is built but not exercised is labelled experimental in the release notes; one with no artifact fails explicitly (C).
- **Minimum usable first public release (an alpha):** an unmodified Kafka client, in a project that has only the published artifacts, completes a deterministic scenario against the packaged backend, and the result is reported through the JUnit adapter with the right outcome. That is today's first vertical slice (#38) made consumable: it needs the packaged sidecar, the launcher, the programmatic API and the JUnit adapter, and nothing else.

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

## Open questions

- **Names and namespace.** Whether the proposed artifact names are final; whether `studio.goodlabs` can be verified on Maven Central; whether a BOM is needed.
- **Assembling `kestrel-core`.** Merged jar or a few published modules with an `internal` marker; how its jar keeps ArchUnit's guarantees visible.
- **Domain defaults vs the adapter.** Should `SuitePolicy.failsBuild(outcome)` (no policy given) treat `Inapplicable` as failing, so the domain and JUnit defaults agree?
- **Native binaries.** Code signing and notarization for macOS and Windows (an unsigned binary can be quarantined); whether `darwin-amd64` and `linux-arm64` are exercised in CI or published as experimental; binary size and whether to ship an all-platforms convenience artifact.
- **Parent death.** The portable way for the sidecar to exit when its JVM dies (a closed control connection works; stdin watching and Windows job objects are alternatives).
- **A Gradle (and Maven) helper** to resolve the platform classifier, versus a documented dependency block.
- **Java baseline.** 17 now (ADR-0002); when a consumer needs 21 for the extension.
- **The scenario catalog.** What is versioned with the core and what can release independently; how a scenario declares the minimum core it needs.
- **Provenance tooling.** Which attestation and SBOM tooling the release gates require, and from which release.
- **CLI.** Scenario syntax and how a non-JVM workload supplies the "application under test" (deferred with the CLI).
