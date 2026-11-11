# ADR-0007: Kafka release, protocol and feature compatibility

**Status:** Proposed. For architectural review; the model is not implemented (#24) and the ADR is not Accepted.

## Context

KESTREL runs the same resilience scenarios across Kafka releases, client implementations and simulator backends. Today the only statement of "which Kafka" is `ClusterSpecification.protocolVersion`, a `KafkaVersion` such as `3.7`. That field conflates things Kafka keeps separate:

- A **release** is a label for what was shipped. It does not say which wire-protocol versions a given broker accepts, and it does not say which features are on.
- Wire-protocol versions are **negotiated per API**, between a particular client and a particular broker, through `ApiVersions`. One release supports a range for each API, and a client uses the highest version both sides know.
- **Features** are a third axis. Some are finalized cluster-wide as numeric feature levels. Some depend on broker configuration. Some also need the client to opt in. Classic consumer groups versus the KIP-848 consumer protocol is the clearest case: per the Kafka documentation the new protocol became generally available in Kafka 4.0, yet nothing changes unless the broker enables it (`group.coordinator.rebalance.protocols`) and the consumer selects it (`group.protocol=consumer`). The release number alone predicts neither. Transaction-protocol evolution is the same shape: KIP-890's server-side defense is governed by the `transaction.version` feature level, and the client has to speak a matching version. (These facts are examples of the model's shape, not entries in a catalog; each one must be verified against its source when it is recorded.)
- **Client configuration** is a fourth axis, independent of the broker: library version, and protocol modes chosen by configuration.
- **Backend capabilities** (ADR-0004) are a fifth, and they are about the *simulator*: which faults, observations and mutations it can honor. A backend can implement every capability yet present the wrong Kafka, and a backend can present Kafka 4.0 faithfully while lacking a fault.

Treating these as one number makes two failures easy. A scenario for a 4.0 feature runs against a 3.x target, fails for a reason unrelated to resilience, and is reported as a backend defect. Or a simulator accepts an API version, the scenario passes, and nobody notices it never exercised the protocol it claims to test.

ADR-0004 already defines the machinery for the simulator axis: preflight, runtime capabilities, derived requirements, and a rule that a rejection after negotiation is an error. This ADR adds the Kafka axes beside it. It refines ADR-0004; it replaces nothing.

## Decision

### Five distinct things

| Axis | Question it answers | Who declares it | Changes with |
| --- | --- | --- | --- |
| Kafka release target | Which Kafka does the scenario *intend* to run against? | The scenario or suite (`ClusterSpecification`) | The test plan |
| API versions | Which versions of each API does this broker accept? | The broker (backend), observable through `ApiVersions` | The release, per API |
| Features | Is a named behavior available and active on this cluster? | The broker's release plus its configuration | Release and broker configuration |
| Client configuration | What does the *workload's* client support and choose? | The workload adapter | Library version and client config |
| Backend capabilities | Can this *simulator* honor the faults, observations and mutations the scenario uses? | The backend (ADR-0004) | The simulator |

The axes are evaluated by different parties and fail differently (see Outcomes), so they stay separate types, separate checks and separate vocabulary. **Compatibility ids never appear inside capability ids, and capability ids never carry a release.** ADR-0004's `fault.<phase>.error.api-N.code-N` stays exactly as it is: a fault that needs a particular API version states that as an API-version requirement, instead of multiplying ids by version.

### The target replaces the protocol version

`ClusterSpecification.protocolVersion` is replaced by a **Kafka target**: the intended release (a release label, what `KafkaVersion` is today) plus the broker configuration that decides feature activation where the scenario cares. A release label is an *intent*. It is never evidence of what a started cluster does.

### A compatibility profile describes what a cluster presents

A **compatibility profile** is a value, JDK-only, that states:

- the release it presents;
- for each API, the supported version range, keyed by the **numeric Kafka API id** so that an API the framework has no name for stays representable (as for fault rules, ADR-0004);
- for each feature, a state: **absent** (the release does not have it), **available but disabled**, **enabled**, or **unknown** (it cannot be established);
- for features finalized as levels, the level.

A profile is per broker. The first implementation presents the same profile for every broker, but the model is keyed by broker id from the start, so a **mixed-version cluster** is a profile that differs between brokers rather than a redesign. How a cluster-wide answer is derived from per-broker profiles is a rule defined when mixed versions are implemented (an API version is usable by a client only if every broker that client may reach supports it, so the cluster answer is an intersection). Rolling-upgrade orchestration is out of scope.

Two profiles exist for one run, and they are never merged:

- the **declared profile**: what the compatibility registry says the target presents, and what a backend says in preflight it can present;
- the **effective profile**: what the started session reports it actually presents.

### Requirements are Kafka-axis requirements

A scenario, or a scenario variant, states **compatibility requirements**, separate from capability requirements:

- an API version range for a numeric API id;
- a feature in a required state (for example *enabled*), or at a level;
- a client protocol mode (the workload must be configured for it).

They are evaluated by a pure domain function over a profile. The result is **satisfied**, **unsatisfied**, or **indeterminate** (the profile does not know). Indeterminate is never read as satisfied.

### A small, verified registry, not a release database

What each release presents comes from a **compatibility registry**: a deliberately small set of facts, each with a source reference and the release it was verified against. It starts with the few facts the first scenarios need (the consumer-group and transaction examples above) and grows only when a scenario needs another. KESTREL does not hand-maintain a map from every release to every feature to every API version; the combinations are too many, and several depend on configuration. The registry is an **outbound port** in the application layer with a first, in-process adapter, so the data source can change without touching the core. Anything the registry does not know is *unknown*, and unknown is resolved by runtime evidence or reported, never assumed.

### Negotiation: four checks in a fixed order

1. **Static compatibility.** The domain evaluates the scenario's compatibility requirements against the *declared* profile for the target. No backend is involved and nothing is provisioned. Unsatisfied is *inapplicable* (below). Indeterminate carries forward.
2. **Backend preflight** (ADR-0004). The backend is asked, for the target and the requirements, whether it can present the required profile and provide the derived capabilities. A backend that cannot present the target, or lacks a capability, answers `Unsupported(PREFLIGHT)`. Indeterminate requirements that the backend cannot settle also end here as `Unsupported`, with the reason that compatibility could not be established, rather than running on an assumption.
3. **Runtime check.** After start the session reports its *effective* profile. It is compared with the profile the backend promised in preflight and with the requirements. A deviation after negotiation succeeded is a broken promise: **`InfrastructureError`**, consistent with ADR-0004's rule for capabilities, and never `Unsupported`, so a skip policy cannot hide it.
4. **Observed client negotiation.** The workload's client does its own negotiation with the backend. What it actually did is visible in the event trace (the requests and versions observed, ADR-0006). A scenario variant may state **premises** about it, for example that a consumer-group heartbeat request of the new protocol was observed. Observation can only *confirm or contradict* what was selected; it never upgrades a profile or rescues an unsatisfied requirement. A violated premise means the workload did not do what the variant assumed. That is a defect in the scenario or its workload configuration, not in the backend and not a failure of the property under test.

Checks 1 and 2 run before anything is provisioned. Checks 3 and 4 are where an indeterminate profile is finally tested against reality.

### Scenario variants

One semantic scenario can have several **variants**. The scenario holds what is shared: its intent, its cluster needs, and its **assertions** (the recovery contract). A variant holds what differs: an **applicability condition** (compatibility requirements: release, features, client mode, API ranges), the **steps** that drive that protocol, and the premises of check 4.

- **Selection is exact.** Exactly one variant's applicability must hold. Zero holding is *inapplicable* (or *unsupported* if only indeterminacy prevents deciding). More than one holding is **ambiguous**, which is a definition error. There is no priority order and no "first match".
- **Ambiguity is detected as early as information allows**: when the scenario is validated against its declared targets, and again at selection. It never resolves by picking one.
- **There is never a silent fallback.** If no variant applies, the scenario does not run a weaker variant, and it does not run a variant with some requirements dropped.
- **Capabilities are derived from the selected variant**: its steps plus the shared assertions, exactly as ADR-0004 derives them today. A variant that is not selected contributes nothing to negotiation, so a backend is never asked for what the scenario will not use.
- **The result records the choice**: the selected variant and the compatibility reasoning (the profile evaluated, the requirements, the verdicts), so a reader can see why this variant ran and on which evidence.

Assertions stay shared. If a variant truly needs a different assertion, that is a different scenario, not a variant.

### Outcomes

ADR-0004's taxonomy gains two outcomes, because the two new failure kinds are neither a backend gap nor a failed property:

| Outcome | Meaning | Examples |
| --- | --- | --- |
| `Inapplicable` | The registry establishes that the scenario cannot meaningfully run on this Kafka target. A fact about Kafka, not the simulator. | A KIP-848 variant against a release that does not have the feature; a required feature known to be disabled by the target's configuration. |
| `Invalid` | The scenario or its configuration is wrong. Neither the backend nor the property is at fault. | Ambiguous variants; a violated premise (the client did not use the protocol the variant assumes); requirements discovered to contradict each other at run time. |
| `Unsupported` | (ADR-0004, unchanged) A required capability, or a required profile the backend cannot present or settle, is missing. | A backend that cannot present the target; compatibility that could not be established. |
| `InfrastructureError` | (ADR-0004, extended) The backend broke a promise it made in negotiation. | The effective profile deviates from the one promised in preflight. |

Neither new outcome can become `Passed`. `SuitePolicy` handles them separately: `Inapplicable` may be configured to skip, like `Unsupported`, and stays visible in reports; `Invalid` always fails the build, since it means a definition needs fixing, and is never skippable. A self-contradictory requirement set that is visible at build time (for example one that demands a feature both enabled and disabled) is rejected when the scenario is constructed. It is not a run and so not an outcome.

### Clean Architecture

- **Domain** holds the profile, requirement and verdict types and the pure evaluation function. JDK only, as ADR-0001 requires. No Kafka client types and no simulator types.
- **Application** owns the registry port, the new ordering in `ScenarioExecutionService` (static check before preflight, effective-profile check after start), and the extended `ClusterBackend.preflight` and `ClusterSession` accessors. It depends on the domain and outbound ports only.
- **Backends** present profiles and report effective ones. Compatibility logic specific to kfake (what it can emulate) lives in the kfake backend. The core never branches on a backend.
- **Session-scoped ports are unchanged.** The effective profile is one more read on `ClusterSession`, alongside `runtimeCapabilities()`.

## Acceptance tests (for the implementation, #24 and #25)

| Scenario | Expected result |
| --- | --- |
| A KIP-848 requirement against a target whose release lacks the feature | `Inapplicable`; the backend is never asked |
| The same requirement against a target with the feature available but disabled by configuration | `Inapplicable`, with the configuration named |
| The same requirement against a target with the feature enabled | Static check satisfied; backend preflight runs |
| A requirement on a feature the registry does not know | Indeterminate: never assumed satisfied; settled at runtime or `Unsupported` |
| An API id unknown to the framework | Representable in a profile and a requirement, and survives a round trip |
| A backend that cannot present the target | `Unsupported(PREFLIGHT)`, not `Inapplicable` |
| An effective profile that deviates from the promised one | `InfrastructureError`, not `Unsupported` |
| A variant premise the trace contradicts | `Invalid` |
| A scenario with two variants whose conditions both hold | Rejected as ambiguous; neither runs |
| A scenario with no applicable variant | `Inapplicable`; no weaker variant runs |
| Classic and KIP-848 variants of one scenario | Each selected only where its condition holds; assertions are shared |
| Capability derivation | Uses the selected variant only; an unselected variant's needs are not negotiated |
| A result | Records the variant, the evaluated profile and the verdicts |
| `Inapplicable` or `Invalid` under any `SuitePolicy` | Never `Passed`; `Invalid` always fails the build |

## Questions for review

1. **Two new outcomes or fewer.** `Inapplicable` and `Invalid` keep "a fact about Kafka", "a defect in the scenario" and "a gap in the simulator" apart, which is the point of this ADR, and each maps to a different action for whoever reads the report. The alternative is `Unsupported` with a reason category. That keeps the taxonomy small but lets one `SuitePolicy` flag skip both a simulator gap and a scenario that never applied. The recommendation is two outcomes.
2. **Registry as a port.** The registry is a port with an in-process first adapter, so facts can later come from a resource file or a generated source. The alternative is facts as plain domain constants, which is simpler until the first fact needs a config-dependent rule. The recommendation is the port.
3. **How a target carries feature-relevant configuration.** As typed feature toggles (`feature X enabled`), or as raw broker settings that the registry interprets (`group.coordinator.rebalance.protocols=...`). Typed toggles keep the core free of Kafka config names; raw settings avoid inventing a second vocabulary for them. The recommendation is raw settings in the target, interpreted only by the registry, so the core never names a Kafka config key.
4. **Renaming `KafkaVersion`.** It now means a release label, not a protocol version. Renaming it to `KafkaRelease` is clearer but touches every call site. The recommendation is to rename it in the implementation PR, with the `ClusterSpecification` change, so the misleading name does not outlive its meaning.
5. **Where premises are evaluated.** Check 4 reads the event trace, so it overlaps with assertions. The recommendation is to evaluate premises in the runner before assertions, as a separate step that yields `Invalid`, so a premise failure is never reported as a failed assertion.

## Consequences

- A scenario for a newer feature stops looking like a broken backend when run against an older target: it is reported as inapplicable, with the evidence.
- A simulator that merely accepts an API version no longer satisfies a compatibility requirement. Satisfaction comes from the declared profile, then the effective profile, then observed behavior.
- The cost is real: two more outcomes, a registry to curate, and an extra evaluation stage before preflight. The registry is deliberately small to keep the curation cost bounded, and a fact is added only when a scenario needs it.
- Mixed-version clusters are possible later by varying per-broker profiles; the first implementation does not build them.
- ADR-0004's capability ids, derivation and no-silent-pass rule are untouched. This ADR adds a second set of requirements beside them, evaluated first.
- Real-Kafka conformance (#26) is the check on the registry itself: a declared profile is a claim, and the conformance matrix is where it is compared with a real broker's `ApiVersions` and feature metadata.
