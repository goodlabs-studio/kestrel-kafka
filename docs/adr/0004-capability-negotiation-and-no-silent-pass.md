# ADR-0004: Capability negotiation and the outcome taxonomy

**Status:** Accepted

**Implementation:** Verified. Preflight, runtime negotiation and the outcome taxonomy are implemented, and `HonestyCheck` with `ContractRegistry` fails a backend that advertises a capability without its contract. The backend failure kinds are never collapsed (#160): besides `CapabilityMissing`, `Timeout`, `Cancelled`, `TransportFailure`, `ObservationLost` and `Closed`, a backend reports `NotFound`, `AlreadyExists`, `InvalidArgument`, `ResourceExhausted`, `Unresolved` (a mutating call whose effect is unknown) and `Unrecognised`; `ClusterGate.failed` ends a scenario or an opening on any of them as an `InfrastructureError` whose detail names the kind (an `InvalidArgument` during an admitted run is not `Invalid`), and the backend contract suite requires the refusals of every backend.

> **Refined by [ADR-0015](0015-fault-model.md) (accepted, #119).** The fault model extends this ADR additively; nothing accepted here changes.

## Context

Simulators differ in Kafka fidelity. Limiting the framework to what every backend can do would cap it at a simplistic lowest common denominator. A test that silently passes because a required fault could not be injected is worse than no test.

## Decision

### Capabilities

Backends declare fine-grained capabilities as open string ids (`CapabilityId`), such as `produce.after-apply-disconnect`, not a flag like `supports_faults`. Scenarios declare the capabilities they require. A scenario is never rewritten to fit a weaker backend.

`CoreCapabilities` names the four optional parts of a session (fault arming, cluster mutation, observation, state inspection). A port whose capability is not advertised rejects operations with `BackendError.CapabilityMissing`; it never ignores them.

> **Refined by [ADR-0007](0007-kafka-compatibility.md).** Kafka release, API-version and feature compatibility is a separate axis from backend capabilities, evaluated and resolved before capability negotiation and checked again against the started session, and the taxonomy gains `Inapplicable` and `Invalid`. Capability ids, derivation and the no-silent-pass rule are unchanged.

### Preflight and runtime

- **Preflight** (`ClusterBackend.preflight`) combines static capabilities with the requested configuration. Under ADR-0007 compatibility resolution precedes it, and it negotiates the capabilities of the selected variant. It provisions nothing and runs before any cluster exists. A miss is `Unsupported(PREFLIGHT)`.
- **Runtime** (`ClusterSession.runtimeCapabilities`) is what the started session actually supports, always a subset of what the backend advertises. It is checked again after start. A miss is `Unsupported(RUNTIME)` and the session is closed without anything being armed.

`ScenarioExecutionService` enforces both gates and owns session lifecycle.

### Support is negotiated, not a property of the scenario

A scenario definition states backend-independent behavioural and evidence requirements. Whether it is supported is the result of negotiating those requirements against the selected backend implementation, its version, its configuration and the protocol variant; it is never stored in the definition. (On the remote wire this invariant is enforced since #205, **Proposed**: `ScenarioDefinition` has no backend or backend options, the run's `ExecutionTarget` carries them, and the definition digest never depends on the target; ADR-0017, "Owner-approved corrections of 2026-11-23".) So the same immutable definition can be `Unsupported` on one backend, run on another, and run on the first after an upgrade, without being edited. An unsupported requirement is refused explicitly (`Unsupported`, never `Failed`: the behaviour was never tested) and never weakens the scenario. A backend that advertises a capability and then fails to honour it is not `Unsupported`: it is a contract violation, an `InfrastructureError` (below). Some capabilities belong to the KESTREL execution engine (ordered steps, and later parallel steps), not to a backend; their availability does not depend on one, although an individual step may need a backend capability. Verified by `SupportIsNegotiatedTest` (#205).

### Required capabilities are derived, not trusted

A scenario's required capabilities are `Scenario.requiredCapabilities()`: what its steps and assertions need, derived from them, plus any the author states in `Scenario.requirements` (for example one tied to the cluster configuration). A scenario cannot under-declare, because the derivation is not optional. This matters because whether a fault can be honored depends on its phase, the Kafka API, the action and the error code.

- Every step and assertion reports what it needs: `PrepareObservation`, `AwaitObservation` and assertions need `observation.events`, a standalone `Mutate` step needs `cluster.mutation` and `cluster.mutation.<kind>`, and `Inject` needs what `FaultRule.requiredCapabilities()` returns.
- A fault rule needs `fault.arming` plus one qualified id. The ids are exact strings and backends advertise each one they can honor. Every action is qualified by the Kafka API of the request it applies to, so a backend can say it disconnects after applying a Produce but not a Fetch:

| Rule action | Capability |
| --- | --- |
| any rule | `fault.arming` |
| `ReturnError` | `fault.<phase>.error.<api>.<error>`, for example `fault.after-apply-before-response.error.api-0.code-7` |
| `DisconnectConnection` | `fault.<phase>.disconnect.<api>` |
| `ApplyMutation` (applied because a request matched) | `fault.<phase>.mutation.<api>.<kind>` |

`<phase>` is the kebab-case `RequestPhase`. `<api>` is `api-N` and `<error>` is `code-N` (`code-negN` for a negative code), where N is the numeric Kafka id.

**The numeric id is canonical.** Names such as `Produce` or `REQUEST_TIMED_OUT` come from `KnownKafkaIds`, a registry that grows. An id built from a name would change when a name is added, although the Kafka API and error are the same, so names are for display and diagnostics only. (`api-0` is Produce; `code-7` is `REQUEST_TIMED_OUT`.)

**A mutation applied because a request matched is a different operation from a standalone mutation.** A rule needs only its own `fault.<phase>.mutation.<api>.<kind>` id. It does not also require `cluster.mutation` or `cluster.mutation.<kind>`, which describe the independent cluster mutation port. A backend may support either without the other, even if it uses one implementation for both.

The set of ids is large by design, since the kfake spike showed capabilities genuinely differ by phase, API and error. If advertising them one by one becomes unwieldy, grouping or wildcards can be added later; do not weaken the exact derivation to get there.

### A rejection after negotiation is an error, never skippable

A missing capability is `Unsupported` only while it is being **negotiated**: at preflight, and when starting the session. Once negotiation has succeeded the scenario is executing, and the backend has promised every required capability. From then on, **every** `CapabilityMissing` is reported as `InfrastructureError`, whichever capability it names:

- If it names a negotiated capability, the backend broke a promise (a contract violation).
- If it names one the scenario did not require, the operation needed something the scenario did not declare: a defect in the scenario, the runner or the backend contract.

Neither is a legitimate reason to skip a test. Reporting either as `Unsupported` would let a suite using `UNSUPPORTED_IS_SKIP` skip, and so hide, the defect. A dedicated scenario-definition error may replace `InfrastructureError` for the second case later.

The same holds for what a runner *returns* (#17). Support and applicability are settled before the runner is called, so an `Unsupported` or `Inapplicable` outcome returned by the runner is reported as `InfrastructureError` by `ScenarioExecutionService`, as is a runner that returns nothing. The runner interface keeps `ScenarioOutcome` as its return type (a narrower type would add a second outcome hierarchy for no gain); the service is the enforcement point. A runner that discovers mid-run that a capability is missing throws `CapabilityMissing`, which is handled as above.

### Outcomes

| Outcome | Meaning |
| --- | --- |
| `Passed` | Required faults ran and every assertion held. Cannot contain a failed assertion. |
| `Failed` | Ran but did not meet its contract: `ASSERTION_FAILED`, or `DEADLINE_EXCEEDED` for the scenario's own deadline |
| `Unsupported` | A required capability is missing; carries which, and whether found at preflight or runtime |
| `Cancelled` | The caller cancelled. Distinct from a deadline |
| `InfrastructureError` | The backend could not start, run or reliably observe the scenario. A backend timeout or transport failure is this, not a scenario deadline |

No outcome other than `Passed` can become a pass.

#### Outcomes of a fault the scenario arms (review of 2026-11-19, #68)

A scenario that arms a fault (an `Inject` step) depends on that fault having happened, so what became of it is part of the verdict, decided only on the run's **complete** trace and after a lost, gapped or incomplete trace has already been an `InfrastructureError`:

| What the complete trace shows | Outcome |
| --- | --- |
| The rule never matched a request: the run did not exercise the fault | `Invalid`. An unexercised scenario says nothing about how the application recovers, so it is neither `Passed` nor `Failed` |
| The rule matched and the backend, which supports the fault, recorded no `FaultApplied` for that request: it could not execute as promised | `InfrastructureError`. The backend broke a promise; it is not the scenario's fault and is never `Unsupported` |
| The rule matched but another acting rule executed on the same request: the backend applies one acting rule per request, composition being deferred (ADR-0015) | `Invalid`. The scenario cannot be run as described |
| The fault executed and the recovery assertions fail | `Failed(ASSERTION_FAILED)`, carrying every result |
| The fault executed and every assertion holds | `Passed` |

Deadline and cancellation keep their precedence (cancelled, then deadline exceeded, then the verdict). The two `Invalid` cases never turn into a pass or a failed assertion.

### Suite policy

`SuitePolicy` decides only whether a result fails the build. `UNSUPPORTED_IS_SKIP` lets unsupported scenarios through; `UNSUPPORTED_IS_FAILURE` fails the build, for suites where every scenario must be runnable. Under both, an unsupported scenario keeps its `UNSUPPORTED` status and stays visible in reports.

### Contract tests and honesty

Backend contracts are layered:

- **Core contract** (mandatory for every backend): lifecycle, idempotent close, session isolation, runtime capabilities within advertised ones, preflight consistent with capabilities, unsupported ports rejecting operations.
- **Capability contracts** (apply only to backends advertising the capability, and always apply once advertised): for example `FaultArmingContract`.
- **Honesty check** (mandatory): every advertised capability must have a registered contract, and the backend's test class must implement it. A backend cannot advertise a capability without running its contract, and a capability cannot be advertised before its contract is written.

## Consequences

The catalog can grow without waiting for every backend to implement every feature, and CI can choose how strict to be about gaps. Cost: contracts must be written before capabilities can be advertised, which is intended.
