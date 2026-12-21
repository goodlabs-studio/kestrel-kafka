# KESTREL Architecture and Invariants

**Status:** Normative architectural map  
**Scope:** Ownership, boundaries, dependency direction, and invariants. Detailed behavior remains in accepted ADRs and executable contracts.

## Architecture at a glance

| Boundary | Responsibility | Constraint |
| --- | --- | --- |
| Java domain/application core | Scenarios, steps, semantic faults, capabilities, observations, outcomes, and execution orchestration | Must not depend on Go/kfake, gRPC, consumer products, or infrastructure-specific types |
| Public Java consumer API | In-JVM access to the Java execution engine | Expresses domain semantics; not a façade over kfake internals |
| Versioned external consumer control API (`kestrel.remote.v1`) | Non-JVM access to the **same Java engine** | A first-class consumer surface; do not confuse it with the backend wire protocol. It is Experimental and pre-1.0 (ADR-0017 accepted the baseline on 2026-11-23 and its extensions C139 to C217 on 2026-11-27); a later amendment stays Proposed until accepted |
| Backend SPI / ports | Session-scoped contracts between Java orchestration and pluggable backends | Backend mechanics stay behind ports; unsupported capabilities are explicit |
| Go kfake sidecar and backend wire | Initial programmable backend, including internal control transport | Internal implementation boundary, not the public consumer API |
| Kafka data plane | Connections from Kafka clients to advertised broker endpoints | Native Kafka protocol; not tunneled through per-request consumer-control calls |

The public Java and future external APIs are **consumer boundaries**. The Java-to-sidecar protocol is a **backend boundary**. Similar transport technology does not make these the same API.

## Dependency and ownership rules

1. **Domain inward, infrastructure outward.** Core behavior must not import adapter, RPC, or backend implementation details. Infrastructure implements ports; composition/bootstrap selects implementations.
2. **Java owns orchestration and results.** A sidecar may execute backend-local actions but does not determine KESTREL's public scenario semantics or fabricate success.
3. **Backend-local atomicity stays local.** Fault matching/application and wire-level mechanics must respect the backend's actual capabilities. Do not add synchronous cross-process callbacks to the Kafka request path as a substitute for an atomic local rule.
4. **Capability declarations are contracts.** Qualify support at the needed phase, API, or action granularity; reject behavior outside advertised support. Compatibility/variant selection and capability negotiation are different concerns.
5. **Observations are evidence, not decoration.** Preserve substantiated request, response, fault, connection, and causal relationships. Unknown attribution remains unknown; sequence/order does not by itself prove causality.
6. **Lifecycle is explicit.** Model session and broker ownership, endpoint reachability, closure/cleanup, and concurrent activity consistently. Maintain existing close-before-drain semantics until an accepted ADR changes them.
7. **No product leakage.** Consumer-product-specific assertions and fixtures remain in the consumer's own test repositories; KESTREL exposes reusable generic constructs.

## Time and acceleration boundaries

Behavioral time is execution-owner scoped, distinct from real infrastructure/watchdog time. Preserve one scenario engine and the native Kafka data plane when adding an acceleration mechanism; backend timers and client internals belong behind their respective ports/adapters. No global clock or assumption that a blocked native participant or an empty socket is quiescent; preserve causality, pending work, independent evidence, cancellation, isolation and cleanup. These are design constraints, not an assertion of distributed clock support. See the [accelerated execution design direction](../design/accelerated-scenario-execution.md).

## Contract and change control

Consult the [ADR index](../adr/README.md), especially ADRs covering observations (0006), compatibility/variant selection (0007), consumer API/distribution (0008), endpoints/topics (0010/0011), step execution (0012), and response attribution (0013). The index and the ADR texts, not this abbreviated list, determine their current authority and implementation state.

Do **not** promote unresolved proposals into architectural facts, and do not treat implementation as acceptance: a Proposed amendment (for example, a remote API addition or a kfake patch not authorised under ADR-0018) stays Proposed however much of it exists. Amend the authoritative ADR and obtain acceptance before changing a contract.

For a new design, describe which boundary owns each operation and which accepted contract authorizes its behavior. If these cannot be answered, resolve the architecture before implementation.
