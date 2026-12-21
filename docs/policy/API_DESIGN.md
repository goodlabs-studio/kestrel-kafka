# KESTREL API Design Policy

**Status:** Normative design policy; **not** an approved specification of the eventual API surface.

**Destination:** [`API_VISION.md`](API_VISION.md) states the durable consumer experience and end-state acceptance criteria that API changes are evaluated against. It defines the destination, not implementation status, and does not override accepted ADRs.

## Governing rule

**Design the whole API surface before implementing it in slices.** Do not accumulate public methods, message types, or RPC endpoints around the immediate issue until they happen to resemble an API. Conversely, do not implement speculative features simply because the design considers their evolution.

The design must cover the **public Java consumer API** and **versioned external consumer control API** together, over the same Java-owned scenario execution semantics. Keep the backend SPI and internal Java↔Go sidecar protocol separate; they are not alternate consumer APIs. Java and remote representations may differ idiomatically without changing meaning.

## Design the semantic model first

Before stabilizing signatures or protobuf messages, specify the complete consumer workflows and the following cross-cutting contracts:

| Area | Questions the design must settle |
| --- | --- |
| Entry points and lifecycle | How are execution, session creation, close, cancellation, and cleanup initiated and owned? |
| Scenario/step model | How are scenarios composed, validated, started, advanced, and completed? What is atomic or ordered? |
| Topology and endpoints | What broker/topic configuration is supported? What is mutable, and when? |
| Faults and triggers | How are rules armed, matched, applied, counted, released, and rejected when unsupported? |
| Capabilities and compatibility | How is support advertised, negotiated, and constrained by Kafka API/phase/action and variant? |
| Timing and execution policy | Which durations are semantic, which may vary, how is supported acceleration selected and admitted, and how are effective timing, client provenance, causality and real-time watchdogs represented without changing the definition? |
| Observations and evidence | How are events queried or streamed, ordered, correlated, attributed, and marked unknown or lost? |
| Results and errors | What constitutes Passed, Failed, Invalid, Unsupported, Inapplicable, InfrastructureError, or Cancelled? |
| Identity and concurrency | What are the identities, ownership boundaries, ordering guarantees, retries, and idempotency rules? |
| Versioning and evolution | What can clients rely on across versions? How are additive and breaking changes handled? |

Use representative end-to-end BDD scenarios—including negative and remote-client workflows—to stress the model. Consider multiple backends and future capabilities as **design pressures**, not commitments to implement them now.

## Consistency and extensibility rules

- Give each concept one domain meaning across Java and remote APIs. Specify conversion or information-loss rules explicitly; do not duplicate independent scenario engines.
- Favor small, composable public abstractions with explicit ownership, state transitions, and failure modes. Avoid API-specific special cases that cannot generalize.
- Make unsupported and unknown states representable; do not use permissive defaults that hide incomplete support.
- Design asynchronous operations, cancellation, bounded observations, and lifecycle races deliberately; a happy-path method list is not an API design.
- Keep protocol schema evolution, Java source/binary compatibility, and Kafka protocol compatibility distinct. Respect accepted compatibility rules, including applicable ADR-0008 policies; do not assume new enum/sealed-type cases are always non-breaking.
- Avoid leaking backend wire messages, sidecar connection details, and test-framework types into consumer contracts.
- Preserve accepted ADR behavior. Proposed ADRs and open issues may motivate alternatives but cannot silently redefine existing semantics.

## Required design review before implementation

A public-surface proposal should contain: (1) consumer workflows and Given/When/Then scenarios; (2) domain concepts and lifecycle/state model; (3) Java API sketch; (4) versioned remote API sketch; (5) mapping between them; (6) capability, error, evidence, and concurrency semantics; (7) compatibility/evolution policy; (8) explicit out-of-scope features; and (9) ADR conflicts, unresolved choices, and validation plan.

Review the **whole proposed surface** before approving implementation issues. Afterwards, implementation may proceed in cohesive vertical slices with tests; a slice must conform to the reviewed design rather than inventing an isolated surface. Material design changes require revisiting the whole model and the affected ADRs.

The [ADR index](../adr/README.md) is authoritative for which API-related choices are Accepted versus Proposed and how completely they are implemented. Do not present provisional API work as settled merely because it appears here.
