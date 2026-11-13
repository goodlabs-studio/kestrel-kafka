# AGENTS.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

KESTREL is a framework for running repeatable Kafka failure and recovery scenarios against replaceable cluster backends (kfake first). The **scenario catalog and execution semantics are the product; simulators are replaceable infrastructure.** The repo is at the foundation stage: contracts, ports, a test-double backend, architecture enforcement, the control protocol with its Java adapter, and the production kfake backend exist. The step engine (`StepScenarioRunner`, ADR-0012) exists; there is no scenario catalog, YAML or CLI yet. See `docs/ARCHITECTURE.md` and the ADRs in `docs/adr/`; they are authoritative.

## Commands

**Before committing, run what CI runs:** `./gradlew build` (it generates the Go bindings, builds the sidecar, runs the Go vet and race tests, and runs the contract suite against the real sidecar, so Go must be on the PATH). To run the Go commands alone, generate the bindings first: `./gradlew :kestrel-backends:kfake:generateGoWire`, then in `kestrel-backends/kfake`: `go build ./... && go vet ./... && go test -race ./...`.

Use the wrapper from the repo root (Git Bash or CI; it is committed with the executable bit).

```text
./gradlew build                                   # compile (-Werror), all tests, contract suite, architecture rules
./gradlew :kestrel-domain:test                    # one module
./gradlew :kestrel-domain:test --tests 'studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicyTest'
./gradlew :kestrel-domain:test --tests '*SuitePolicyTest.skipPolicyDoesNotFailTheBuildButTheOutcomeStaysUnsupported'
./gradlew :kestrel-tests:architecture:test        # ArchUnit rules only
./gradlew :kestrel-tests:backend-contract:test    # contract suite against the stub

./gradlew :kestrel-backends:kfake:generateGoWire                                 # generated Go bindings (git-ignored); needed before go commands
./gradlew :kestrel-tests:kfake-backend:test                                       # the backend contract suite against the real Go sidecar
cd kestrel-backends/kfake && go build ./... && go vet ./... && go test -race ./...    # Go module incl. spike tests
./gradlew -Pkestrel.spikes :kestrel-spikes:kfake-java-client:test              # opt-in: Java client spike (needs Go on PATH)
```

There is no separate lint task. `-Werror` with an explicit `-Xlint` list (in the root `build.gradle.kts`) is the lint. Java level comes from `kestrel.javaRelease` in `gradle.properties` via a toolchain, currently 17, so **no pattern-matching `switch` or other preview features**; `instanceof` patterns, records and sealed types are fine.

## Architecture (the part that spans files)

Ports and adapters; dependencies point inward:

```text
adapters ─► application ─► domain
backends ─► application (port.out) ─► domain
bootstrap ─► application + adapters + backends     (only place implementations are known)
scenarios ─► domain + application port.in
```

- **`kestrel-domain`** depends on the JDK only. Types are immutable records and sealed interfaces. Kafka API keys and error codes are numeric (`KafkaApiKey`, `KafkaErrorCode`) with a name registry, not closed enums, so unknown ids stay representable. Request phases (`RequestPhase`) and connection events (`ConnectionEvent`) are deliberately separate. Cluster mutations are modelled once (`ClusterMutation`); a rule triggers one through `RuleAction.ApplyMutation`.
- **`kestrel-application`** owns the ports. Everything a backend does is **session-scoped**: `ClusterBackend` is a stateless handle (`capabilities`, `preflight`, `start`); `ClusterSession` owns the cluster and exposes `faults()`, `mutations()`, `observations()`, `state()`. Ports for capabilities a session does not advertise must **throw `BackendError.CapabilityMissing`, never no-op**. `ScenarioExecutionService` gates on capabilities at preflight (before provisioning) and at runtime (after start), owns session lifecycle, and delegates steps to an injected `ScenarioRunner`; `StepScenarioRunner` is the step engine (ADR-0012): one observation trace per run from sequence 1, a workload supplied by the caller through `WorkloadDriver` (started once the first `WaitFor` is armed), a deadline (`Failed(DEADLINE_EXCEEDED)`), interrupt as cancellation, and assertions evaluated only on a trace the backend has completed, which the runner learns by **closing the session** and waiting for the subscription to complete (loss, a gap or no completion is an `InfrastructureError`; a scenario with no assertions, or an application assertion with no workload, is `Invalid`). `PremiseTrace` still has no implementation (#34). `BackendError` kinds map to different `ScenarioOutcome`s and must not be collapsed. A scenario's required capabilities are **derived** from its steps and assertions (`Scenario.requiredCapabilities()`, with ids qualified by phase, Kafka API, action and error and built from numeric Kafka ids, per ADR-0004), and any `CapabilityMissing` raised after negotiation succeeded is an `InfrastructureError`, never `Unsupported`. A runner that returns `Unsupported` or `Inapplicable` (or nothing) is likewise an `InfrastructureError`.
- **`kestrel-bootstrap`** is the composition root. `ServiceLoader` discovery of `BackendProvider` lives here only; backends register through `META-INF/services/studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider`.
- **Kafka compatibility (ADR-0007)** is a separate axis from capabilities and is settled first, before provisioning (`CompatibilityGate`). `ClusterSpecification` carries a `KafkaTarget` (release plus raw broker settings), scenarios carry `ScenarioCompatibility` (requirements plus the workload's declared `ClientProfile`), and `CompatibilityEvaluator` is a pure three-valued function (indeterminate is never satisfied; a profile lists only what it knows). `ClusterBackend.resolveCompatibility` (default: `Unsupported`) is asked before `preflight`, and `ClusterSession.effectiveCompatibility` is checked against the promise after start; a deviation is `InfrastructureError`. Compatibility ids never go inside capability ids. A `Scenario` may have `variants` (`ScenarioVariant`: applicability, its own steps, runtime premises; assertions stay shared and shared steps next to variants are rejected). The gate selects one with the pure three-valued `VariantSelector` (never an order or a fallback) and returns `Scenario.resolve(variant)`; `requiredCapabilities()` throws on an unresolved scenario, so capabilities always come from the selected variant. `ExecuteScenario.run` returns a `ScenarioResult` that records the selection; a violated `RuntimePremise` (checked through an optional `PremiseTrace`) turns a pass or failure into `Invalid`. The registry is an outbound port with a first adapter in `kestrel-adapters/compatibility-registry`; add a fact only with its source, and leave anything unverified out so it stays unknown.
- **Outcomes:** only `ScenarioOutcome.Passed` is a pass. `Unsupported`, `Inapplicable`, `Invalid`, `Cancelled`, `InfrastructureError` and `Failed` never convert to a pass. `SuitePolicy` decides only whether `Unsupported` fails the build, never the status; `InapplicablePolicy` does the same for `Inapplicable`, and `Invalid` always fails the build.
- **Events:** `eventId`, `ruleId`, `requestId`, `causedBy` are distinct (`RuleArmed` has no request). `sequence` is observation order only, not processing order or causality. There is no total-order promise across independent requests.
- **Fault rules** are self-describing and executed atomically inside the backend at one phase of one request. The engine arms them ahead of time and is never in the request path.

### Backend contract suite

`kestrel-tests/backend-contract` is a library in `src/main` built from JUnit interfaces with default `@Test` methods. A backend's test class implements `CoreBackendContract` and `HonestyContract` always, plus one capability contract for each capability it advertises. Capability contracts are registered in `ContractRegistry`; `HonestyCheck` fails if a backend advertises a capability that has no registered contract or whose test class does not implement it. So **a capability cannot be advertised before its contract is written.** Observation (ADR-0006) has `ObservationContract` for `observation.events` and one contract per `observation.event.<type>`; observation is independent of fault injection, so the test class supplies an `ObservationTraffic` (ordinary requests and closing a connection) and arming is required only by the event types about rules, and the contract is itself checked against an in-memory double with deliberate flaws (`ObservationContractBitesTest`). The in-memory stub is a test double for orchestration, not evidence that a second simulator is possible.

### Control protocol (ADR-0010)

`kestrel-protocol/src/main/proto/kestrel/control/v1/control.proto` is the single schema (version 1) for Java and Go. `kestrel-adapters/grpc` compiles it with Gradle (pinned `protoc` and `protoc-gen-grpc-java` from Maven Central, versions in `gradle/libs.versions.toml`; nothing installed, nothing generated is checked in) and implements `ClusterBackend` and `ClusterSession` over it. Public surface: `GrpcClusterBackend` and `GrpcBackendOptions`; the rest is `.internal`, generated classes are `.wire`, and all domain/wire mapping is `WireMapper`. `GrpcClusterBackend.connect` negotiates the protocol version before anything else. Failures keep their kind (typed `ControlError` in the trailers); malformed wire values are `TransportFailure`, never defaults. Observation is one bidirectional stream per subscription (a start, then credit): `onSubscribe` only after the backend's `Subscribed`, gaps and repeats fail the subscription, and demand is granted to the backend as credit, so flow control is per event and end to end (byte windows cannot do it for small events). A client names its session (`session_id`); start is idempotent, close is valid in any state and remembers the id. The adapter never advertises `state.inspection` (v1 carries no state queries). Its tests run the backend contract suite against `HostedBackend`, a Java host of the protocol (test code); the double comes from `backend-contract`'s test fixtures. The real Go sidecar runs the same suite in `kestrel-tests/kfake-backend`.

### Architecture enforcement

`kestrel-tests/architecture` (ArchUnit, `src/main` classes only) fails the build on dependency violations, including generated wire types leaking out of `adapters.grpc` or into its public API; `CoreDependenciesTest` fails if a transport library reaches the core's runtime classpath. A **new production module must be added to that module's `build.gradle.kts` test classpath or it is not inspected**; adapter modules must be added before they get code. Rules that select a still-empty package (scenarios, transport types) allow empty selection, so they bite as soon as code appears.

### Deferred on purpose

Protobuf and gRPC types may only ever appear in `adapters.grpc` and the Go backend, never in the domain, application or scenarios. Adapters (except `compatibility-registry` and `grpc`), scenarios, conformance and end-to-end modules are placeholders. Do not change domain contracts to accommodate kfake limitations; report them and propose alternatives.

## Go backend

`kestrel-backends/kfake` is a standalone Go module whose build steps (generating the wire code, building the sidecar, running vet and the race tests) are driven by Gradle so everything uses the same pins. It is the production kfake backend: a sidecar that serves the control protocol and hosts one kfake cluster per session (ADR-0011). Packages: `adapter/capability` (what is advertised and what a rule needs; the Java scheme of ADR-0004), `adapter/cluster` (one kfake cluster, the executor control, the effective profile), `adapter/requestmatch` (request identity and occurrence counting, ADR-0005: an occurrence counts requests, never entities, and the engine must be installed before any other control), `adapter/recorder` and `adapter/observe` (the event recorder and what is recorded through it, ADR-0006; `observe` records `RequestObserved`, `RuleArmed`, `RuleMatched` and, from the fault layer, `FaultApplied`), `adapter/session` (a session and the registry that owns lifecycle: client-chosen ids, idempotent start, close valid in any state, closed ids never restarted, sessions owned by their control connection), and `adapter/control` (the gRPC service and all translation to the generated wire types). A rule is armed through the engine; the executor control, registered after the engine, answers with an error or closes the connection in the same turn of kfake's request loop. The backend advertises only what a contract proves (before-apply faults on Produce, a leader move, four event types); `ResponseWritten`, `ConnectionClosed` and after-apply or before-send faults need a transport view and are refused with the missing ids until that exists. **`internal/wire` is generated by `./gradlew :kestrel-backends:kfake:generateGoWire` and git-ignored: never check it in, and run the task after a fresh checkout or a schema change.** `internal/boundaries` tests the import rules. CI runs the Go tests under the race detector (`-race` needs cgo and a C compiler). The feasibility spike (`spike/`, `spike/transportfault`, `cmd/spike-broker`, verdicts in `docs/spikes/kfake-feasibility.md`) stays as a canary for kfake behavior and is isolated from production code. Read that report before extending the backend: kfake cannot natively apply a request and then lose the acknowledgment (a `ListenFn` wrapper does it, and it stays experimental until it has its own contract), `Fault.When` counts entities rather than requests, and Produce identifies topics by ID.

Only the kfake backend may import kfake or franz-go, and within it only `adapter/cluster` and `adapter/requestmatch` (a test enforces it). kfake requires **Go 1.26**; `go.mod` is the source of truth and CI reads the version from it. The Java client spike lives in `kestrel-spikes/` and is excluded from the default build. `kestrel-tests/kfake-backend` launches the built sidecar and runs the backend contract suite against it through the gRPC adapter, with an unmodified Apache Kafka client making the traffic.

## Conventions

- Namespace: Java packages and Gradle group `studio.goodlabs.kafka.kestrel`; Go module `github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake`.
- Line endings are LF everywhere via `.gitattributes` (CRLF only for `*.bat`, `*.cmd`, `*.ps1`); the repo is developed on Windows.
- Work is tracked in GitHub issues on `goodlabs-studio/kestrel-kafka`; branches are named `<issue-number>-<slug>`. **Every commit message must link back to its parent issue** (`Refs #<n>`, or `Closes #<n>` on the commit that completes it).
- Keep the main `README.md` up to date with each PR: if a change affects status, layout, commands, architecture or milestones, update the README in the same PR.
- Keep `docs/adr/` up to date. An architectural decision (module boundaries, ports and contracts, capability semantics, transport, language or tooling) gets a new ADR in the same PR. A change that contradicts or refines an existing ADR updates it, or adds a new ADR that supersedes it, and `docs/ARCHITECTURE.md` is reconciled with it. Never leave an ADR stating something the code no longer does.
