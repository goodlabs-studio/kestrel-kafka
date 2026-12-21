# KESTREL Project Principles

**Status:** Normative project policy  
**Scope:** Durable goals, constraints, and engineering priorities. Specific accepted ADRs define detailed contracts; proposals do not.

## Mission and boundaries

KESTREL (Kafka Edge-case Simulation, Testing & Resilience Evaluation Lab) is a general-purpose framework for repeatable tests of Kafka protocol, failure, and recovery behavior using lightweight, programmable backends. It complements, rather than replaces, testing against real Kafka clusters.

- KESTREL owns generic scenario semantics, orchestration, capability negotiation, observations, and outcomes.
- KESTREL must not depend on any consumer's product concepts, fixtures, proxy internals, or product-specific assertions. A consumer is not an architectural constraint.
- The initial kfake sidecar is one backend implementation, not the definition of KESTREL's public model.
- KESTREL owns verification of simulator fidelity against real Kafka and of accelerated execution against appropriate references. Consumers own the real SUT, product-specific assertions and integration risks outside qualified simulation coverage.
- Portability across backends is a design goal, **not a claim of verified parity**. Do not claim real-Kafka conformance without evidence.

## Non-negotiable principles

1. **Correctness over convenience.** Explicitly reject unsupported, ambiguous, or unprovable behavior. Never convert uncertainty into a passing test.
2. **Behavior before mechanics.** Define observable semantics independently of backend, transport, process boundaries, and testing framework.
3. **Evidence must justify claims.** Distinguish observed facts from inference. Preserve causality and request/connection identity where the contract requires them; represent unknown attribution explicitly.
4. **Repeatability.** Prefer deterministic scenario behavior, controlled fault activation, reproducible outcomes, and diagnosable traces. Exact thread or event interleavings need not be identical unless part of a contract.
5. **Backend independence.** Advertise capabilities precisely; refuse unsupported operations. Do not emulate a feature by silently weakening its semantics.
6. **Coherent public contracts.** Design an API surface as a whole before implementing it incrementally. Do not add one-off public operations solely to unblock a ticket.
7. **Minimal justified abstraction.** Support extensibility through explicit contracts and realistic workflows, not speculative frameworks or features without a use case.
8. **Architectural continuity.** Preserve established ownership and dependency boundaries. A locally convenient change is not grounds to bypass an accepted decision.
9. **Product claims are executable contracts.** Every advertised behavioural capability needs reproducible acceptance evidence and a documented consumer workflow. Use a demanding downstream integration consumer, not an architectural dependency. Prioritize deterministic execution, reusable and externally composable scenarios, coherent language-neutral APIs, explicit capability boundaries and trustworthy verdicts. Before the first release, prefer justified, reviewed architectural corrections over compatibility with unpublished intermediate contracts.
10. **Executable contracts over inventories.** Derive scenario availability and execution applicability from executable definitions, executor admission and backend capabilities. Derive conformance claims from actual qualification evidence, recorded against the scenario revision, the Kafka version and the observed API versions. Track unfinished work in issues, by the missing capability, not by scenario. Do not maintain duplicate support matrices, implementation inventories or progress counts as permanent product artifacts.
11. **Fast, faithful execution.** Extensive real-SUT Kafka testing in routine CI is a product goal. Remove avoidable elapsed-time costs; preserve timing, ordering, absence, fault and evidence obligations. Explicitly qualify acceleration and never silently substitute a different client, profile, backend, timing semantics or implementation under test.

## Execution efficiency

- Treat scenario wall-clock latency, suite throughput and resource cost as product quality attributes, separate from KESTREL's build performance. Measure before/after changes affecting them using representative workloads and equivalent obligations; justify unavoidable waits and regressions.
- Prefer causal events and complete scoped evidence to fixed waits. A point-in-time witness, quiet interval, or reaching a current log boundary alone does not prove the absence of later causally relevant effects. See [efficient scenario execution](../development/test-determinism.md#9a-efficient-scenario-execution).
- Distinguish incidental timing, relative timing constraints, semantic durations and infrastructure watchdogs. Adjust incidental timings only through coherent explicit configuration; preserve semantic durations and relative constraints, using qualified virtual time where appropriate. Never derive success from a watchdog or an unproven quiescence claim.
- Keep tests of KESTREL, real-Kafka conformance, and tests using KESTREL distinct. Verify internal mechanisms with controlled time and real implementations wherever feasible, retain real-time integration for claims that depend on it, and put reusable fidelity qualification in KESTREL. Do not shift the generic verification burden to consumers.
- Unmodified SUT testing remains a first-class workflow. Controlled-time or modified clients may be qualified and opted into, never assumed equivalent or substituted for the actual client or application under test. Record effective profiles and provenance; preserve existing capability and outcome honesty.

## What we optimize for

Optimize for **correctness and architectural coherence**, then for **fast, faithful consumer scenario execution**, **fast development feedback**, **low context overhead and effective AI-agent autonomy**, **complete behaviorally meaningful increments**, **efficient review**, and **traceability**. Small issue or PR size is not a goal in itself. Prefer a larger, self-contained vertical slice to many context-heavy, half-integrated changes.

## Decision discipline

- This document states long-lived policy; the [ADR index](../adr/README.md) records specific decisions and their status.
- Distinguish an ADR's **decision status** from its **implementation status**. Proposed designs are not binding contracts and must not be described as implemented.
- If a new requirement conflicts with a principle or accepted ADR, surface the conflict and seek an explicit decision. Do not quietly redefine the contract in code, tests, or an issue.
- When a discussion establishes a lasting rule, persist it in this document or an ADR rather than relying on chat history.

## Where information lives

Each kind of information has one authoritative home; other documents reference it instead of keeping a copy.

- **Policies** (`docs/policy/`) define principles and ownership rules.
- **ADRs** define the current decision and its rationale. An ADR is not an append-only development journal: when an amendment is accepted, fold it into the normative sections, keep the rationale, provenance and materially important rejected alternatives, and leave Proposed amendments clearly separate. Decision status stays independent of implementation status.
- **Executable contracts** (tests, schemas, capability declarations) establish behavior.
- **Consumer documentation** (`docs/guide/`, `docs/reference/`) explains usage and states only what is verified.
- **GitHub issues** track planned work and unresolved requirements.
- **Git history** preserves superseded designs, status reports and earlier revisions; do not keep them in an archive directory.
