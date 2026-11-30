# ADR-0007: Kafka release, protocol and feature compatibility

**Status:** Accepted. Revised after architectural review: the KIP-848 activation example, three-valued variant selection, and a separate client-compatibility source. The review accepted the five recommendations below.

**Implementation:** Implemented (#24, #25) with one verified fact in the registry. The matrix of initial Kafka and client targets is not chosen yet (#26). See [Implementation status](#implementation-status-24).

## Context

KESTREL runs the same resilience scenarios across Kafka releases, client implementations and simulator backends. Today the only statement of "which Kafka" is `ClusterSpecification.protocolVersion`, a `KafkaVersion` such as `3.7`. That field conflates things Kafka keeps separate:

- A **release** is a label for what was shipped. It does not say which wire-protocol versions a given broker accepts, and it does not say which features are on.
- Wire-protocol versions are **negotiated per API**, between a particular client and a particular broker, through `ApiVersions`. One release supports a range for each API, and a client uses the highest version both sides know.
- **Features** are a third axis. Some are finalized cluster-wide as numeric feature levels. Some depend on broker configuration. Some also need the client to opt in. Classic consumer groups versus the KIP-848 consumer protocol is the clearest case, and it shows that **activation rules are release-specific**. In the Kafka 3.x early-access and preview releases the server side had to be switched on by broker configuration. From Kafka 4.0 the server side is on without configuration, governed by the `group.version` feature level, and what remains explicit is the *consumer's* choice (`group.protocol=consumer`). So the broker side is a function of the release and its feature level, the client side is a separate declaration, and the release number alone predicts neither. A model that assumed one activation rule for all releases would produce false results, which is why the broker side is interpreted by release-specific rules (see the registry). Transaction-protocol evolution is the same shape: KIP-890's server-side defense is governed by the `transaction.version` feature level, and the client has to speak a matching version. (These facts are examples of the model's shape, not entries in a catalog; each one must be verified against its source, for the specific release, when it is recorded. An unverified activation rule is *unknown*, never assumed.)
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

The target carries broker settings as the user wrote them. They are not interpreted by the core: the registry interprets them with **release-specific rules and the release's authoritative defaults** (a setting that is absent means that release's default, not "off"). The same key can mean different things on different releases, so the interpretation is keyed by release.

### A compatibility profile describes what a cluster presents

A **compatibility profile** is a value, JDK-only, that states:

- the release it presents;
- for each API, the **supported** version range (what `ApiVersions` advertises), keyed by the **numeric Kafka API id** so that an API the framework has no name for stays representable (as for fault rules, ADR-0004);
- for each feature, a state: **absent** (the release does not have it), **available but disabled**, **enabled**, or **unknown** (it cannot be established);
- for features finalized as levels, the level.

A profile is per broker. The first implementation presents the same profile for every broker, but the model is keyed by broker id from the start, so a **mixed-version cluster** is a profile that differs between brokers rather than a redesign. How a cluster-wide answer is derived from per-broker profiles is a rule defined when mixed versions are implemented (an API version is usable by a client only if every broker that client may reach supports it, so the cluster answer is an intersection). Rolling-upgrade orchestration is out of scope.

Two profiles exist for one run, and they are never merged:

- the **declared profile**: what the compatibility registry says the target presents, and what a backend says in preflight it can present;
- the **effective profile**: what the started session reports it actually presents.

### The workload declares its client

A broker profile cannot say whether the workload's client supports or selects a protocol mode. The workload adapter therefore declares a **client profile** before execution: the client library and version, the protocol modes it supports, and the modes its configuration selects (for example `group.protocol=consumer`), and which API version ranges it can speak. It is a separate value from the cluster profile, and is a claim by the workload adapter, checked later by observation (stage 5), not trusted for what actually happened on the wire.

### Requirements are Kafka-axis requirements

A scenario, or a scenario variant, states **compatibility requirements**, separate from capability requirements, in three kinds. Each is evaluated against its own source, and the sources are never merged into one input:

| Kind | Example | Evaluated against | When |
| --- | --- | --- | --- |
| **Broker requirement** | a feature enabled or at a level; an API range | the cluster profile (declared, then effective) | static check, preflight, runtime |
| **Client requirement** | the client selects the consumer protocol | the workload's declared client profile | static check, before provisioning |
| **Runtime premise** | a heartbeat request of the new protocol was observed | the event trace (ADR-0006) | after the run starts |

All three share one pure domain evaluator and one result type. The result is **satisfied**, **unsatisfied**, or **indeterminate** (the source does not know). Indeterminate is never read as satisfied.

**API ranges.** A broker's profile gives what it *supports*; a requirement gives a range the scenario accepts. A broker requirement is satisfied when the two ranges **intersect**: the broker can speak some version the scenario accepts. That is a claim about the broker only. Which version the client actually *uses* is a different claim and is tested by a runtime premise on the observed request versions, never inferred from the ranges.

### A small, verified registry, not a release database

What each release presents comes from a **compatibility registry**: a deliberately small set of facts, each with a source reference and the release it was verified against. It starts with the few facts the first scenarios need (the consumer-group and transaction examples above) and grows only when a scenario needs another. KESTREL does not hand-maintain a map from every release to every feature to every API version; the combinations are too many, and several depend on configuration. The registry is an **outbound port** in the application layer with a first, in-process adapter, so the data source can change without touching the core. Anything the registry does not know is *unknown*. Unknown is settled only by backend evidence at preflight (next section), or reported as `Unsupported`; it is never assumed and never discovered by provisioning.

### Negotiation: five stages in a fixed order

One rule governs unknowns: **compatibility is settled before provisioning, and runtime only verifies the promise that settled it.** A requirement still indeterminate when resolution ends is `Unsupported`; the framework does not start a cluster to find out.

Variant selection needs compatibility facts, and capability negotiation needs a selected variant. To avoid a cycle, **compatibility resolution is separate from, and strictly precedes, capability negotiation**. Stages 1 to 4 run before anything is provisioned.

1. **Static compatibility evaluation.** The domain evaluates the broker requirements of every variant against the *declared* cluster profile and the client requirements against the workload's declared client profile. No backend is involved. The output is a verdict per requirement and per variant (satisfied, unsatisfied, indeterminate) and the list of unresolved facts. Nothing is selected and no capability is derived yet.
2. **Backend compatibility resolution.** The backend is asked only about the unresolved *compatibility* facts, for the target, still without provisioning: for example, whether it will present a stated feature state. This question carries no capability requirements, because none can be derived yet. Evidence that settles a fact turns it into an explicit promise, recorded in the declared profile; a backend that cannot present the target answers `Unsupported(PREFLIGHT)`. Facts it cannot settle stay indeterminate. (Runtime discovery of unknowns is not a default. If it is ever wanted it is a distinct, explicitly negotiated mode, with its own ADR.)
3. **Exact variant selection.** The domain re-evaluates the variants with the promises from stage 2 and applies the three-valued rules (see Scenario variants): one variant is selected, or the result is `Invalid` (ambiguous), `Inapplicable` (none apply), or `Unsupported` (still unresolved). Only a selection ends this stage with something to run.
4. **Capability derivation and negotiation.** Capabilities are derived from the selected variant and the shared assertions, exactly as ADR-0004 derives them, and negotiated through preflight (ADR-0004). A missing capability is `Unsupported(PREFLIGHT)`. An unselected variant contributes nothing.
5. **Provision, verify, observe.** After start the session reports its *effective* profile, compared with the promises from stages 2 and 4 and with the requirements. A deviation after negotiation succeeded is a broken promise: **`InfrastructureError`**, consistent with ADR-0004's rule for capabilities, and never `Unsupported`, so a skip policy cannot hide it. Then, as the run proceeds, **runtime premises** are checked against the event trace (the requests and versions observed, ADR-0006), for example that a consumer-group heartbeat request of the new protocol was observed. Observation can only *confirm or contradict* what was selected; it never upgrades a profile or rescues an unsatisfied requirement. A violated premise means the workload did not do what the variant assumed (including a client profile that over-claimed). That is a defect in the scenario or its workload configuration, not in the backend and not a failure of the property under test.

The ADR does not fix API signatures. Stages 2 and 4 may be two backend operations or one preflight operation with explicitly separated phases. Either way the contract must let stage 2 be asked without capability requirements, and stage 4 be asked with exactly the selected variant's.

### Scenario variants

One semantic scenario can have several **variants**. The scenario holds what is shared: its intent, its cluster needs, and its **assertions** (the recovery contract). A variant holds what differs: an **applicability condition** (compatibility requirements: release, features, client mode, API ranges), the **steps** that drive that protocol, and its runtime premises (stage 5).

- **Selection is exact and three-valued.** Each variant's applicability evaluates to satisfied, unsatisfied or indeterminate (a variant is unsatisfied if any requirement is, indeterminate if none is unsatisfied and any is indeterminate, otherwise satisfied). Over all variants:

  | Variants | Result |
  | --- | --- |
  | Exactly one satisfied, all others unsatisfied | Select it |
  | More than one satisfied | `Invalid`: the selection is ambiguous |
  | One satisfied and at least one indeterminate, or none satisfied and at least one indeterminate | **Unresolved.** The indeterminate variant might also apply, so the known one is not selected. Seek backend compatibility evidence (stage 2); if it stays unresolved, `Unsupported` |
  | All unsatisfied | `Inapplicable` |

  There is no priority order and no "first match". Capabilities are not derived from any variant until selection is unambiguous.
- **Ambiguity is a definition error only when the overlap is established for the evaluated target.** Two variants whose conditions *could* overlap under some configuration are not invalid if, for every target in the suite, exactly one holds. Validation against the declared targets rejects a scenario only for a target on which more than one satisfied variant is established, and selection re-checks at run time. It never resolves by picking one.
- **There is never a silent fallback.** If no variant applies, the scenario does not run a weaker variant, and it does not run a variant with some requirements dropped.
- **Capabilities are derived from the selected variant**: its steps plus the shared assertions, exactly as ADR-0004 derives them today. A variant that is not selected contributes nothing to negotiation, so a backend is never asked for what the scenario will not use.
- **The result records the choice**: the selected variant and the compatibility reasoning (the profile evaluated, the requirements, the verdicts), so a reader can see why this variant ran and on which evidence.

Assertions stay shared. If a variant truly needs a different assertion, that is a different scenario, not a variant.

**What a variant may differ in, and what is verified.** The *invariant* a scenario asserts (the record is stored once, the producer recovers) is the scenario's and is the same in every variant. A variant differs in its stimulus, its capability requirements and the *expected observation values* a conformance comparison states for it (ADR-0009: an error code, a field whose presence depends on a protocol version); those are variant-scoped, so a version-dependent value is never an assertion that differs. A different invariant is a different scenario. A variant that does not apply to a Kafka version or configuration does not make its scenario inapplicable: another variant may still reproduce the same behaviour, and a scenario is inapplicable to a target only when all of its variants are.

*Declared applicability is not verified fidelity.* Applicability is stated through what a broker states (API version ranges, features), never as a range of releases. What was verified is the exact Kafka release, client library version and configuration of a retained conformance result (ADR-0009); a range is not extrapolated from it, and a claim is never wider than its retained cells.

### Outcomes

ADR-0004's taxonomy gains two outcomes, because the two new failure kinds are neither a backend gap nor a failed property:

| Outcome | Meaning | Examples |
| --- | --- | --- |
| `Inapplicable` | The registry establishes that the scenario cannot meaningfully run on this Kafka target. A fact about Kafka, not the simulator. | A KIP-848 variant against a release that does not have the feature; a required feature known to be disabled by the target's configuration. |
| `Invalid` | The scenario or its configuration is wrong. Neither the backend nor the property is at fault. | Two variants both satisfied for the evaluated target; a violated premise (the client did not use the protocol the variant assumes); requirements discovered to contradict each other at run time. |
| `Unsupported` | (ADR-0004, unchanged) A required capability, or a required profile the backend cannot present or settle, is missing. | A backend that cannot present the target; compatibility or variant selection still unresolved after preflight. |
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
| A requirement on a feature the registry does not know | Indeterminate: never assumed satisfied; settled by backend evidence at stage 2 or `Unsupported`; no cluster is provisioned to find out |
| Kafka 3.x early-access target vs Kafka 4.0 target, KIP-848 broker requirement | Evaluated by release-specific activation rules; neither release's rule is applied to the other |
| A client profile that does not select the consumer protocol, against a backend that supports it | Client requirement unsatisfied: `Inapplicable`; the broker profile is not consulted for it |
| A client profile that claims the consumer protocol, but the trace shows only classic requests | Runtime premise violated: `Invalid` |
| An API range requirement | Satisfied by range intersection with the supported range; the version actually used is a premise on the trace |
| Variants: one satisfied (capability A), one indeterminate (capability B) | Unresolved: neither selected, no capabilities derived, and stage 2 is asked about compatibility only; `Unsupported` unless stage 2 evidence settles it |
| Stage 2 settles the indeterminate variant as unsatisfied | The satisfied variant is selected, and only then are its capabilities (A) negotiated; B is never requested |
| Variants: two satisfied | `Invalid` (ambiguous) |
| Variants whose conditions could overlap but exactly one holds on every suite target | Accepted |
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

## Decisions on the questions raised

All five recommendations were accepted in review (two outcomes; registry as a port; raw settings with release-specific interpretation; rename to `KafkaRelease` in the implementation PR; premises evaluated before assertions).

1. **Two new outcomes or fewer.** `Inapplicable` and `Invalid` keep "a fact about Kafka", "a defect in the scenario" and "a gap in the simulator" apart, which is the point of this ADR, and each maps to a different action for whoever reads the report. The alternative is `Unsupported` with a reason category. That keeps the taxonomy small but lets one `SuitePolicy` flag skip both a simulator gap and a scenario that never applied. The recommendation is two outcomes.
2. **Registry as a port.** The registry is a port with an in-process first adapter, so facts can later come from a resource file or a generated source. The alternative is facts as plain domain constants, which is simpler until the first fact needs a config-dependent rule. The recommendation is the port.
3. **How a target carries feature-relevant configuration.** As typed feature toggles (`feature X enabled`), or as raw broker settings that the registry interprets. Typed toggles keep the core free of Kafka config names; raw settings avoid inventing a second vocabulary for them. The recommendation is raw settings in the target, interpreted only by the registry with release-specific rules and authoritative defaults, so the core never names a Kafka config key.
4. **Renaming `KafkaVersion`.** It now means a release label, not a protocol version. Renaming it to `KafkaRelease` is clearer but touches every call site. The recommendation is to rename it in the implementation PR, with the `ClusterSpecification` change, so the misleading name does not outlive its meaning.
5. **Where premises are evaluated.** Check 4 reads the event trace, so it overlaps with assertions. The recommendation is to evaluate premises in the runner before assertions, as a separate step that yields `Invalid`, so a premise failure is never reported as a failed assertion.

## Consequences

- A scenario for a newer feature stops looking like a broken backend when run against an older target: it is reported as inapplicable, with the evidence.
- A simulator that merely accepts an API version no longer satisfies a compatibility requirement. Satisfaction comes from the declared profile, then the effective profile, then observed behavior.
- The cost is real: two more outcomes, a registry to curate, and an extra evaluation stage before preflight. The registry is deliberately small to keep the curation cost bounded, and a fact is added only when a scenario needs it.
- Mixed-version clusters are possible later by varying per-broker profiles; the first implementation does not build them.
- ADR-0004's capability ids, derivation and no-silent-pass rule are untouched. This ADR adds a second set of requirements beside them, evaluated first.
- Real-Kafka conformance (#26) is the check on the registry itself: a declared profile is a claim, and the conformance matrix is where it is compared with a real broker's `ApiVersions` and feature metadata.

## Implementation status (#24)

Stages 1 to 3 and 5 are implemented for broker and client requirements. The ADR was accepted once they were (#74).

- **Domain** (`domain.compatibility`): `KafkaTarget` (release plus raw broker settings) replaces `ClusterSpecification.protocolVersion`, and `KafkaVersion` is now `KafkaRelease`. `CompatibilityProfile` (per-API supported ranges keyed by numeric API id, per-feature `FeatureStatus`), `ClusterCompatibility` (per broker, uniform for now, answers are intersections), `ClientProfile`, three requirement kinds (`ApiVersions`, `Feature`, `ClientMode`), the pure `CompatibilityEvaluator`, and `CompatibilityRequirements`, which rejects a self-contradictory set (a feature both enabled and disabled, disjoint ranges of one API) at construction. A profile lists only what it knows: an API or feature it does not list is *unknown*, never unsupported.
- **Outcomes:** `Inapplicable` (with the verdicts as evidence) and `Invalid` exist, and neither is a pass. `SuitePolicy` handles `Unsupported`, and the new `InapplicablePolicy` separately handles `Inapplicable`; `Invalid` fails the build under every policy.
- **Application:** the `CompatibilityRegistry` and `CompatibilityResolution` outbound ports, `ClusterBackend.resolveCompatibility` (asked before `preflight`, with no capability requirements) and `ClusterSession.effectiveCompatibility`. `CompatibilityGate` runs compatibility before capability negotiation and verifies the promise after start. A backend that does not implement `resolveCompatibility` answers `Unsupported`, so it never silently satisfies a requirement; a scenario with no compatibility requirements bypasses all of this.
- **Registry:** the first adapter, `kestrel-adapters/compatibility-registry`, holds one verified fact (the KIP-848 consumer group protocol: absent before 3.7, unknown in the 3.x early-access releases, enabled by default from 4.0, unknown if the target sets `group.coordinator.rebalance.protocols`). The fact comes from documentation and is not yet confirmed against a broker (#26).
- **Choices the ADR left open:** the two-step backend contract is two operations (`resolveCompatibility`, then `preflight`) rather than one with phases. The workload's `ClientProfile` is carried on the `Scenario` (as `ScenarioCompatibility`) until a workload port exists to declare it.
- **Variants and premises were #24's open items and are now #25** (next section).
- **Cluster-wide rules (review of #28):** an API requirement is judged on the common intersection of every broker's range, so brokers supporting `0..1` and `2..3` do not satisfy an accepted `0..3`; a broker that states no range leaves it indeterminate unless the known ranges already conflict. The gate rejects, as `Unsupported(PREFLIGHT)`, a promise whose release or broker count differs from the requested `ClusterSpecification` (the count and the release; broker ids are not constrained, since the target does not specify them), whatever the requirements say. After start, the effective broker set must equal the promised one: a missing or an unexpected broker is an `InfrastructureError`.

## Implementation status (#25)

Variants, three-valued selection, runtime premises and the selection record are implemented.

- **Shape.** A `Scenario` gains `variants` (empty means the scenario has one way to run). A `ScenarioVariant` is a name, an applicability (`CompatibilityRequirements`), its own steps and its `RuntimePremise`s. Intent, cluster, shared compatibility requirements and the **assertions** stay on the scenario, so they are not duplicated. A scenario with variants takes its steps only from the selected variant: shared steps next to variants are rejected, because they would be ambiguous. Variant names are unique, and a variant whose requirements contradict the shared ones is rejected when the scenario is constructed.
- **Selection is exact.** The pure `VariantSelector` applies the three-valued table above: one satisfied and the rest unsatisfied is selected; more than one satisfied is `Ambiguous`; any indeterminate variant makes the selection `Unresolved` even when another is satisfied; all unsatisfied is `NoneApplies`. There is no order and no fallback. `CompatibilityGate` runs it twice: statically, then again with the backend's promise (which turns an unknown into a settled fact). Ambiguity is reported as soon as it is established, before the backend is asked. A scenario without variants is one implicit variant, so the single path and the variant path are the same code.
- **Outcomes.** Ambiguity is `Invalid` (never skippable). No variant applying statically is `Inapplicable`. A selection still unresolved after the promise, or no variant that the promised profile can present, is `Unsupported(PREFLIGHT)`, as for a single requirement. After the promise, a variant the backend contradicts is out, so a backend that presents an early-access feature as off lets the classic variant be selected, and one that cannot say leaves the selection unresolved.
- **Capabilities.** `Scenario.resolve(variant)` returns the scenario as it runs: the variant's steps, the shared assertions, the shared and variant requirements together, and the variant's runtime premises, so resolving cannot drop what makes a run valid. A resolved scenario also remembers that it is one (`isResolved`) and is not accepted for execution on its own: it has lost the other variants, so exactness could not be checked. `ExecuteScenario.run` answers `Invalid` for it, and only the service, which resolves inside the gate, hands a resolved plan to the runner. Supporting manual selection waits for the consumer API (ADR-0008, #30). Deriving a scenario's capabilities includes the observation a premise needs, and the service reads premises from the scenario it runs, never from selection metadata. `requiredCapabilities()` and `derivedRequirements()` throw on a scenario with unselected variants, so capabilities cannot be derived (or negotiated) from steps that may never run. The service resolves first, so preflight, runtime check, the runner and the post-start compatibility check all see the resolved scenario.
- **Premises.** `RuntimePremise.ApiVersionObserved` (a request of an API at an accepted version was observed) is checked by the pure `PremiseEvaluator` (an observed version is compared directly, so a malformed negative one is simply outside the range) against the run's own trace. **That trace is the runner's** (#34): the one subscription it holds from sequence 1 of the run's private session, gap-checked and ended by the backend's completion after the session closed (ADR-0006, ADR-0012). A separate `PremiseTrace` hook was removed, because a second reader of the session could not know the trace was whole. `StepScenarioRunner` evaluates premises once that trace is complete and before any assertion, so a violated premise is `Invalid` (the workload did not do what the variant assumed, so the run says nothing about the property) and is never reported as a failed assertion. Outcomes that mean the run did not complete (cancelled, deadline, infrastructure) are left as they are, and **observation loss is not an absent request**: a lost subscription, a gap or a trace the backend never completed is an `InfrastructureError`, decided before the premises are looked at. The service asks the runner (`ScenarioRunner.verifiesPremises()`); a scenario with premises given to a runner that does not is `Unsupported(PREFLIGHT)`, never passed. A variant with premises also requires the observation capabilities.
- **The result records the choice.** `ExecuteScenario.run` returns a `ScenarioResult` (outcome plus an optional `VariantSelection`: the variant name and the verdicts that selected it); `execute` is the outcome alone. The selection is present whenever a variant was selected, whatever followed.
- **Limits.** Premises are checked only after the run, and only one premise kind exists (an API version was observed). Variant applicability uses the existing requirement kinds, which are positive only: a client "not using" a mode is expressed by the other variant requiring the mode it does use. **Attribution is by session ownership, not by client identity.** Events carry no connection or client identity (ADR-0006), so a premise says "a request of that API at that version was observed in this run's session", not "by the workload". A session is private to its run and only the workload is given its endpoints, which is what makes that reading sound; another client connected by hand could still satisfy a premise. Client identity on `RequestObserved` is the follow-up that would close it. Premises are also decided only at the end of the run. No catalog and no YAML.
