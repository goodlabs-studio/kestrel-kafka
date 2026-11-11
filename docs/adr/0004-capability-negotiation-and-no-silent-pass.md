# ADR-0004: Capability negotiation and the outcome taxonomy

**Status:** Accepted

## Context

Simulators differ in Kafka fidelity. Limiting the framework to what every backend can do would cap it at a simplistic lowest common denominator. A test that silently passes because a required fault could not be injected is worse than no test.

## Decision

### Capabilities

Backends declare fine-grained capabilities as open string ids (`CapabilityId`), such as `produce.after-apply-disconnect`, not a flag like `supports_faults`. Scenarios declare the capabilities they require. A scenario is never rewritten to fit a weaker backend.

`CoreCapabilities` names the four optional parts of a session (fault arming, cluster mutation, observation, state inspection). A port whose capability is not advertised rejects operations with `BackendError.CapabilityMissing`; it never ignores them.

### Preflight and runtime

- **Preflight** (`ClusterBackend.preflight`) combines static capabilities with the requested configuration, such as the protocol version. It provisions nothing and runs before any cluster exists. A miss is `Unsupported(PREFLIGHT)`.
- **Runtime** (`ClusterSession.runtimeCapabilities`) is what the started session actually supports, always a subset of what the backend advertises. It is checked again after start. A miss is `Unsupported(RUNTIME)` and the session is closed without anything being armed.

`ScenarioExecutionService` enforces both gates and owns session lifecycle.

### Outcomes

| Outcome | Meaning |
| --- | --- |
| `Passed` | Required faults ran and every assertion held. Cannot contain a failed assertion. |
| `Failed` | Ran but did not meet its contract: `ASSERTION_FAILED`, or `DEADLINE_EXCEEDED` for the scenario's own deadline |
| `Unsupported` | A required capability is missing; carries which, and whether found at preflight or runtime |
| `Cancelled` | The caller cancelled. Distinct from a deadline |
| `InfrastructureError` | The backend could not start, run or reliably observe the scenario. A backend timeout or transport failure is this, not a scenario deadline |

No outcome other than `Passed` can become a pass.

### Suite policy

`SuitePolicy` decides only whether a result fails the build. `UNSUPPORTED_IS_SKIP` lets unsupported scenarios through; `UNSUPPORTED_IS_FAILURE` fails the build, for suites where every scenario must be runnable. Under both, an unsupported scenario keeps its `UNSUPPORTED` status and stays visible in reports.

### Contract tests and honesty

Backend contracts are layered:

- **Core contract** (mandatory for every backend): lifecycle, idempotent close, session isolation, runtime capabilities within advertised ones, preflight consistent with capabilities, unsupported ports rejecting operations.
- **Capability contracts** (apply only to backends advertising the capability, and always apply once advertised): for example `FaultArmingContract`.
- **Honesty check** (mandatory): every advertised capability must have a registered contract, and the backend's test class must implement it. A backend cannot advertise a capability without running its contract, and a capability cannot be advertised before its contract is written.

## Consequences

The catalog can grow without waiting for every backend to implement every feature, and CI can choose how strict to be about gaps. Cost: contracts must be written before capabilities can be advertised, which is intended.
