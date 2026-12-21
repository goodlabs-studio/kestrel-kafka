# KESTREL — Consumer API Vision

**Purpose:** Durable API end state and consumer-experience acceptance criteria. Use this document to prevent API drift across incremental development, catalogue growth, backend expansion and AI-assisted implementation.

**Authority:** This document defines the desired destination, not current implementation status, exact signatures, a roadmap or permission to change accepted contracts. `PROJECT_VISION.md` defines the product; `PROJECT_PRINCIPLES.md` and `ARCHITECTURE.md` establish invariants; `API_DESIGN.md` governs API design and evolution; `DEVELOPMENT_METHOD.md` governs verification. Accepted repository ADRs govern concrete semantics. Resolve conflicts explicitly; do not silently override accepted decisions or treat desired capabilities as implemented.

## 1. Consumer experience

KESTREL should make Kafka behavioral experiments easy to discover, reuse, adapt, author, execute and diagnose. Ordinary consumers should supply their testing intent and implementation under test, not rebuild generic Kafka testing infrastructure. Advanced consumers must retain precise programmable control.

| Workflow | Desired consumer experience |
| --- | --- |
| Reuse | Discover a catalogue experiment, select an exact revision, bind parameters, choose a target and executor, execute, and inspect the verdict and evidence. |
| Bind an implementation | Supply actual client or application operations and product-specific interventions; KESTREL invokes them in the required sequence and judges the generic Kafka obligations. |
| Compose | Add product-specific behavior and assertions at supported extension points or reuse parameterized fragments without recreating the generic experiment. |
| Author | Construct new portable experiments from strongly typed, composable environment, workload, fault, coordination, witness and assertion primitives. |
| External control | Drive a custom workload explicitly using bounded synchronization, fault coordination and observation admission. |
| Imperative control | Open a programmable cluster, connect arbitrary Kafka clients, inject faults, mutate supported state and inspect evidence without requiring a complete scenario. |

These are complementary workflows, not competing frameworks. Moving from routine reuse to advanced control should not require abandoning the canonical model. Exposing every internal abstraction is not a substitute for flexibility; hiding important semantic choices is not ergonomics.

## 2. One semantic model, two first-class consumer APIs

The public Java API and versioned remote control API expose the same Java-owned experiment semantics. They may differ idiomatically, but neither is secondary or an independent execution engine. Portable definitions, validation, orchestration, capability checks, receipt admission, generic assertions and verdicts have one authoritative owner.

Separate four concepts:

- **Definition:** reusable specification of the experiment, including environment requirements, workload contract, steps, faults, synchronization, observations and obligations.
- **Execution request:** definition + target + workload binding + execution policy. These are orthogonal wherever semantics permit. Changing an executor or backend must not silently change the experiment's meaning.
- **Run:** a live execution with explicit identity, state, ownership, progress, cancellation and cleanup.
- **Result:** canonical terminal outcome, diagnostic information, judged evidence and provenance.

Where supported, qualified timing and acceleration choices belong to the execution policy, orthogonal to managed, consumer-bound or external workload ownership. A change that alters the behavioral obligation instead requires an explicit definition/variant change. Expose the requested and effective timing configuration, client and execution provenance; reject unsupported combinations without silently falling back. Preserve unmodified native-client/SUT workflows. This is a desired contract boundary, not an existing acceleration API.

Definitions and execution requests own no live resources. Invalid combinations are rejected explicitly; typed representations should prevent them where practical. Keep compatibility/variant selection, backend selection, workload execution and runtime policy distinct.

The core must not depend on remote schema types, native client adapters, sidecar mechanics or consumer products. Kafka clients connect directly to advertised Kafka endpoints. Backend-local atomicity stays local; remote workload invocation is not a synchronous callback on the broker request path.

## 3. Public surface and discoverability

Provide a clear primary Java facade with discoverable catalogue, scenario and cluster entry points. Organize the public surface into three levels:

| Level | Responsibility |
| --- | --- |
| Consumer | Routine discovery, configuration, execution, run handles, verdicts and cluster control. |
| Authoring | Typed definitions, builders, factories, identities, fragments, selectors, workload plans, witnesses and assertions. |
| SPI | Explicit extension contracts for backend providers, workload executors and infrastructure integration. |

Ordinary consumer signatures should not expose infrastructure ports inadvertently. Share canonical domain concepts rather than duplicating them in convenience layers. Prefer a coherent execution-request model over mode-specific overload proliferation. Provide idiomatic synchronous execution and asynchronous handles, bounded waiting, structured diagnostics and tracked lifecycle operations. Test-framework integrations use the primary API and canonical outcome policy, not an alternate execution path.

The remote API provides versioned, strongly typed discovery, preflight, run creation, binding, synchronization, imperative control, evidence and result operations. Distinguish execution modes explicitly; unknown features or modes must not degrade to different behavior. Preserve explicit message presence and discriminated alternatives. A small number of meaningful RPCs with clear contracts is preferable to mirroring every Java helper. Language SDKs, when justified, wrap these contracts without reproducing generic orchestration or judgment.

## 4. Workload execution and implementation binding

Represent workload requirements explicitly; no-workload, typed operation plans and consumer-controlled workloads must not be conflated. Execution modes should support:

- **Managed:** KESTREL coordinates a reusable installed executor that performs the declared operations.
- **Consumer-bound:** KESTREL coordinates declared operations performed by the consumer's actual implementation, in-process or remotely.
- **External:** the consumer drives an explicitly coordinated workload lane, with KESTREL owning scenario synchronization, fault semantics and generic judgment.
- **Native Java workloads:** support nonportable callbacks where justified; arbitrary local code need not be remotely serializable.

Managed and consumer-bound execution share canonical operation and evidence contracts. Both Java and remote consumers must be able to test their own implementation without reconstructing the experiment's operation sequence. Remote bindings receive host-driven typed invocations and return actual observations through an explicit session lifecycle; they do not transfer executable code. The consumer declares supported operations and interventions, not a recipe-specific interpreter.

Choose native-client operations when testing native behavior, and exact-wire operations when protocol precision is required. Do not silently substitute one for the other. Externally controlled execution remains available when managed or bound execution cannot express the consumer's needs; it is not the default substitute for missing remote binding ergonomics.

## 5. Portable authoring and composition

Expose a strongly typed vocabulary for logical topology, topics and partitions, actors and client identities, native and exact-wire operations, ordered and concurrent steps, bounded repetition, conditional behavior, barriers, checkpoints, interventions, fault lifecycle, independent witnesses and assertions, where supported by the selected capabilities.

Use stable symbolic identities for cross-references in definitions, receipts and evidence. Inserting or reordering actions must not silently retarget an existing assertion. Prefer explicit resource addressing that supports multi-topic and multi-actor experiments over assumptions tied to one recipe. Design for realistic future requirements without committing to speculative implementation.

Distinguish three forms of composition:

- **Additive extension:** strengthens an existing experiment without removing obligations or invalidating its execution contract.
- **Reusable fragment:** a parameterized, composable behavioral building block with explicit inputs, identities and obligations.
- **Derived definition:** deliberately changes an experiment and records its lineage; does not claim unchanged behavioral identity or inherited guarantees automatically.

Additive insertions require conservative noninterference guarantees for both steps and workload actions. Read-only and nonmutating operations are not necessarily neutral: they can affect selectors, fault occurrence, request counts, client state, attribution or timing windows. Use explicit author-declared insertion contracts with verified footprints and behavioral fixtures. If neutrality cannot be established, require derivation rather than weaken the base experiment.

## 6. Operation and evidence algebra

New experiments should ordinarily be expressed by composing existing primitives, not by extending KESTREL's Java types, wire schema, executor dispatch and oracle vocabulary for each recipe.

Distinguish native-client primitives, exact-protocol operations, coordination primitives and composite behaviors. Prefer reusable fragments for composites when decomposition preserves semantics. A specialized primitive is justified when existing operations cannot preserve atomicity, native-client behavior, protocol precision, bounded execution or causal evidence. Protocol specificity is legitimate; recipe specificity requires justification.

Keep **request, actual observation and expectation** separate. Executors perform operations and report actual results; the canonical engine judges declared obligations. Never synthesize receipts from expected values or delegate generic verdict logic to an executor. Require sufficient typed evidence for verdict-bearing results and effects; completion identities alone do not establish observed results. Completion-only primitives are appropriate only where no additional evidence is required, with temporal or other declared semantics enforced.

Build assertions on typed evidence and reusable predicates for equality, cardinality, ordering, causality, absence, recovery and state invariants. Preserve Kafka-specific oracles where generic composition would lose meaning. Consolidate primitives only with positive and negative behavioral equivalence evidence. Do not trade strong typing for arbitrary command names or unvalidated maps; do not optimize for arbitrary reductions in type counts.

## 7. Faults, capabilities and preflight

Make fault identity, selector, scope, occurrence, phase and action explicit. Provide discoverable factories for common combinations without weakening semantics. The ordinary imperative fault API uses tracked lifecycles, including explicit hold resolution and visible uncertain cleanup; raw injection belongs at a deliberate advanced boundary.

Preflight validates the complete execution request and provides actionable diagnostics for definition validity, target compatibility, backend capabilities, executor support, binding requirements and remote features. Distinguish established checks, definite refusals and matters not determinable before execution. Reject unsupported behavior before provisioning where decidable. Never approximate unsupported behavior silently.

Compatibility, capability admission, source verification and distributed-artifact qualification are different claims. Generate qualification evidence from executable contracts and actual provider admission rather than duplicate hand-maintained support matrices. Reduced admission requires a semantic or correctness justification; it must not be used to manufacture passing qualification. Passing on simulation does not establish real-Kafka conformance.

## 8. Evidence, outcomes and lifecycle

Only `Passed` establishes successful behavior. Every declared verdict-bearing obligation must be canonically enforced for authored, catalogue and composed definitions alike. Missing, ambiguous, contradictory or lost required evidence must not yield an unjustified pass.

Preserve the distinct roles of client receipts, observed requests and responses, actual fault application, connection attribution, independent state witnesses and synchronization evidence. A backend witness cannot substitute for required client-visible readback, and a client claim cannot independently establish durable backend state. Prefix matching does not prove absence beyond the prefix. Evidence retention and retrieval are bounded, typed and explicit about incompleteness.

Expose the accepted outcome taxonomy consistently: `Passed`, `Failed`, `Invalid`, `Unsupported`, `Inapplicable`, `InfrastructureError`, `Cancelled`. Distinguish omitted required consumer observations from actual infrastructure failures, admission rejection from terminal outcome, and a caller's wait timeout from a run deadline. Follow accepted precedence rules and test outcome mapping.

Specify resource ownership, concurrency, cancellation, deadlines, cleanup and terminal-state races. Remote mutation and invocation identities must support safe reconciliation after lost acknowledgements. Binding attachment, delivery, receipts, reconnects, fencing and termination need explicit contracts; never blindly replay an ambiguously executed effect. Preserve evidence-loss detection and authoritative run state across progress subscriptions.

## 9. Reproducibility, evolution and distribution

Catalogue revisions identify immutable behavioral definitions. Bind parameters explicitly; expose exact revisions, requirements and supported execution paths. Canonical definition digests must be deterministic across runtimes and equivalent Java/remote representations. Record derivation lineage, selected compatibility variant, provider/backend identity and applicable versions in run provenance; distinguish unknown and self-reported information. Never silently reinterpret an existing revision or select a replacement for a retired one.

Keep Java source/binary, SPI, remote schema and Kafka compatibility policies distinct. Follow accepted change control; preserve semantic guarantees and deterministic encodings. Avoid unnecessary pre-stabilization compatibility baggage, but document and test authorized incompatible changes. Review evolution of the whole consumer surface, not isolated additions.

Unrelated consumers should obtain version-aligned pinned Java artifacts, optional executors, runnable remote host artifacts and usable protocol bindings without repository internals, unpublished dependencies or test-only classpaths. Document executable installation, provider discovery, configuration and lifecycle workflows. Additional SDKs and authoring formats must consume canonical semantics rather than create alternative engines.

## 10. End-state acceptance and drift checks

Use executable BDD workflows through the actual public APIs and pinned artifacts, including negative cases. The vision is realized when:

- Both Java and remote consumers can reuse supported catalogue experiments without generic orchestration, polling loops or duplicated Kafka oracles.
- Both can bind their actual implementation and product interventions while KESTREL owns the generic experiment sequence and judgment.
- Both can author and compose representative portable experiments without unnecessary framework or schema changes; additive extensions preserve original guarantees.
- Both expose coherent preflight, precise fault control, asynchronous execution, cancellation, evidence retrieval, cleanup and diagnosable refusal.
- Consumers can run substantial scenario suites efficiently on realistic SUTs, reuse qualified acceleration where applicable and keep the original obligations and evidence across Java and remote execution. See the [product vision](PROJECT_VISION.md).
- Invalid definitions, unsupported bindings, missing required receipts, ambiguous effects and incomplete evidence cannot falsely pass.
- Equivalent portable definitions retain equivalent semantics and deterministic identity across interfaces; native-only differences are intentional and documented.
- Distributed consumers can reproduce documented workflows; qualification claims are supported by actual behavioral evidence.

For every material API change, ask: does it simplify a real consumer workflow, preserve semantics across boundaries, compose with existing concepts, keep generic ownership in KESTREL, and avoid unnecessary core/wire changes for future experiments? Compare representative before/after consumer code, required concepts, recipe-specific knowledge, orchestration, resource management and external assertions. Line count and type count are secondary; correctness is not negotiable.

**Do not mistake design documents, implemented abstractions, catalogue size, structural admission or passing internal tests for achievement of the API vision.** The measure of success is whether real consumers can express, execute, independently verify and reuse meaningful Kafka experiments with substantially less effort and without weakened guarantees.
