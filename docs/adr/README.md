# Architecture decision records

The ADRs are authoritative. This index says where each one stands and where to look for its enforcement. It does not restate a decision: read the ADR.

Every ADR header carries two independent statuses, because an accepted decision can be only partly implemented:

| | Values | Meaning |
|---|---|---|
| **Decision status** (`Status:`) | `Proposed`, `Accepted`, `Superseded`, `Rejected` | Whether the decision stands. Changes only by a decision. |
| **Implementation status** (`Implementation:`) | `Planned`, `Partial`, `Implemented`, `Verified` | How much of the decision exists. `Verified` means a test that fails the build checks it against the real implementation, not only against a double. A sentence after the value says what is missing. |

When a change moves an implementation forward or contradicts an ADR, update its header in the same PR (see `AGENTS.md`, Conventions).

| ADR | Decision | Implementation | Main modules | Verified by |
|---|---|---|---|---|
| [0001](0001-clean-architecture-dependency-rule.md) Clean Architecture and the dependency rule | Accepted | Verified | all | `ArchitectureRulesTest`, `CoreDependenciesTest` |
| [0002](0002-java-core-go-sidecar.md) Java core, Go kfake sidecar | Accepted | Implemented | `kestrel-domain`, `kestrel-application`, `kestrel-backends/kfake` | `internal/boundaries` (Go import rules) |
| [0003](0003-backend-portability-contract.md) Backend portability contract | Accepted | Partial: portability across a second request-processing backend is unproven | `kestrel-application`, `kestrel-tests/backend-contract` | `CoreBackendContract`, the in-memory double |
| [0004](0004-capability-negotiation-and-no-silent-pass.md) Capability negotiation and the outcome taxonomy | Accepted | Verified | `kestrel-domain`, `kestrel-application`, `kestrel-tests/backend-contract` | `HonestyCheck`, `ContractRegistry` |
| [0005](0005-request-identity-and-occurrence-counting.md) Request identity and occurrence counting | Accepted | Verified | `kestrel-backends/kfake/adapter/requestmatch` | `requestmatch` Go tests (`-race`) |
| [0006](0006-observation-contract.md) Observation contract | Accepted | Verified for kfake | `kestrel-domain`, `kestrel-tests/backend-contract`, `adapter/recorder`, `adapter/observe` | `ObservationContractBitesTest`, `KfakeBackendContractTest` |
| [0007](0007-kafka-compatibility.md) Kafka release, protocol and feature compatibility | Accepted | Implemented; the matrix of initial targets is pending (#26) | `kestrel-domain`, `kestrel-application`, `kestrel-adapters/compatibility-registry` | `CompatibilityEvaluatorTest` |
| [0008](0008-consumer-api-distribution-release.md) Consumer API, distribution and release | Accepted | Partial: distribution, the launcher, the cluster API and the JUnit 5 adapter are implemented; pinned consumption by version and checksum (#122) is implemented as a checksummed archive; the CLI and scenario file adapters are not | `kestrel-dist`, `.github/workflows/release.yml` | `:kestrel-dist:verifyDistribution`, `:kestrel-dist:acceptPinnedConsumption`, `WorkflowSecurityTest`, `PublicApiBoundaryTest` |
| [0009](0009-conformance-contract.md) Conformance matrix and result record | Accepted | Planned: the harness is not built | none yet (`kestrel-tests/simulator-conformance` is a placeholder) | none |
| [0010](0010-control-protocol.md) The control protocol and the gRPC adapter | Accepted (amended at G2, 2026-11-19: additive error kinds, protocol stays v1) | Verified for the schema as it stood; the additive error kinds are planned (B0, #134, #160) | `kestrel-protocol`, `kestrel-adapters/grpc` | `KfakeBackendContractTest` (real sidecar) and the suite against a Java host |
| [0011](0011-kfake-backend.md) The production kfake backend | Accepted | Verified | `kestrel-backends/kfake`, `kestrel-tests/kfake-backend` | `KfakeBackendContractTest`, `EndpointsContract`, `TopicsContract`, `BrokerLifecycleContract`, `ClientRecoveryTest`, `DockerReachabilityWitness` (opt-in) |
| [0012](0012-scenario-runner.md) The scenario runner | Accepted | Verified | `kestrel-application` | `StepScenarioRunnerTest`, `FirstVerticalSliceTest` |
| [0013](0013-kfake-transport-view.md) The transport view of the kfake backend | Accepted | Implemented, experimental: stays so until a second Kafka client passes the same contracts | `kestrel-backends/kfake/adapter/cluster` | `LostAcknowledgmentRecoveryTest`, the transport contracts |
| [0014](0014-cluster-handle.md) The cluster handle for externally orchestrated tests | Accepted (amended at G2, 2026-11-19: await, trace finisher, concurrency and `Closed` rules, pre-1.0 practice) | Implemented (#97); the G2 amendment is planned and its signatures are illustrative | `kestrel-application`, `kestrel-bootstrap`, `kestrel-backends/kfake` launcher | `ScenarioNegotiationOutcomesTest`, `ClusterSpecificationTest`, `ClusterGateTest`, `ClusterOpeningServiceTest`, `RegistryOwnershipTest`, `ManagedProcessTest`, `SidecarExecutablesTest`, `KfakeLauncherTest`, `kestrel-consumer-acceptance` (`PackagedClusterTest`, from the staged artifacts) |
| [0015](0015-fault-model.md) The fault model | Accepted | Partial: the fault lifecycle (handle, bounded wait, disarmAll, restoration, outcome mapping, #68) is implemented; the rest is planned | `kestrel-domain`, `kestrel-application`, `kestrel-tests/backend-contract`, `kestrel-backends/kfake` | `FaultHandleTest`, `FaultLifecycleRunnerTest`, `FaultArmingContract` (accepted design, #119; the other contracts arrive with #56, #58 and #125) |
| [0016](0016-resource-model.md) The resource model of the consumer API | Accepted as the foundation (G2 review, 2026-11-19): sections 1 to 8. Not an acceptance of a coherent whole API; faults, holds, witnesses, topology and remote scenario execution stay proposed | Planned: nothing is implemented as a consumer API; no signature, endpoint or mechanism is fixed here | `kestrel-domain`, `kestrel-application`, a future remote consumer API | none yet (design record in `docs/design/`) |
| [0017](0017-remote-control-api.md) The remote control API | Accepted as the foundation (G2 review, 2026-11-19): sections 1 to 7, with the tiered rule for unknown items replacing one draft sentence. No schema is accepted; remote faults, holds, witnesses, topology and scenario execution stay proposed | Planned: nothing is implemented; the idempotency-key retry-safety contract was validated against a bounded reference model and awaits host-level verification (AC-01 to AC-26, AC-DU1 to AC-DU3; Go and Python conformance suites) | `kestrel-adapters/remote`, `kestrel-host`, generated bindings (all planned) | none yet (design record `docs/design/remote-control-foundation.md`) |
| [0018](0018-kfake-extension-strategy.md) The kfake extension strategy | Proposed | Planned: nothing is implemented; per-capability routes (upstream, fork, wrapper, another backend, boundary), the pinning and canary policy; any upstream proposal, fork or second backend needs separate approval | `kestrel-backends/kfake`, docs only | none yet (decision record, #121) |

## Known gaps between decision and proof

These are tracked work, not layering defects:

- **Portability (ADR-0003).** Only the kfake sidecar processes Kafka requests. The in-memory double tests orchestration, so "the same scenario runs unchanged on two simulators" is an objective, not a result.
- **Transport (ADR-0013).** The wrapper relies on kfake's one-request-per-connection handling, which kfake does not document. It fails closed when it cannot attribute a request, with the one tolerated exception recorded in the ADR (#71). A KESTREL-minted connection identity is observed (#120); replacing fingerprint attribution needs a kfake request-lifecycle id (#7, #121).
- **Conformance (ADR-0009).** Nothing yet compares a backend with real Kafka.
- **Distribution (ADR-0008, ADR-0014).** The launcher and the programmatic cluster API are accepted from the staged artifacts; the JUnit 5 adapter (`kestrel-adapters/junit5`, #99) maps every outcome as the ADR says, is the fourth artifact (`kestrel-junit5`) and runs a deterministic scenario from the staged artifacts; there is no CLI or scenario file adapter, the first-alpha acceptance of #32 passes from the staged artifacts (no mandatory gate is pending; real-Kafka conformance, #26, is waivable by a pre-release), and nothing is published.
