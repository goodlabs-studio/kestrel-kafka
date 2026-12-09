# KESTREL — Desired End State

**Purpose:** Durable product vision and acceptance criteria for the intended end state. Use this document to prevent architectural and product drift. It is not a roadmap, implementation specification, or work tracker. Accepted ADRs govern detailed contracts; the project principles, architecture, API design and development method documents govern engineering decisions.

## Mission

KESTREL (Kafka Edge-case Simulation, Testing & Resilience Evaluation Lab) is a general-purpose framework for deterministic, repeatable Kafka behavioral and resilience testing. Its purpose is to make difficult Kafka experiments practical without requiring each consumer to build bespoke protocol simulation, fault injection, workload coordination and evidence infrastructure.

It serves developers of Kafka clients, proxies, connectors, stream-processing applications and other Kafka-dependent systems. Success means a developer can express a meaningful behavioral experiment, execute it faithfully against the appropriate environment, and obtain a trustworthy, diagnosable verdict with substantially less effort than building the experiment independently.

KESTREL complements conventional integration, compatibility, performance and real-Kafka testing. It is not a claim of universal Kafka simulation fidelity or exhaustive protocol conformance.

## Intended product

| Capability | Desired end state |
| --- | --- |
| Behavioral catalogue | A substantial, reusable, versioned library of Kafka scenarios, variants and composable fragments covering normal behavior, protocol edge cases, faults and recovery. Specifications are portable wherever their required capabilities are available. |
| Programmable testing environment | Configurable Kafka topology, state, endpoints, deterministic fault activation, workload synchronization and observable protocol behavior. Fault phase, scope, identity and occurrence are explicit. |
| Consumer SDK | Coherent public Java and versioned remote APIs for discovering, selecting, authoring, composing, validating, executing, controlling and evaluating scenarios. Consumers can use catalogue scenarios or define their own experiments. |
| Reusable workload execution | Managed execution adapters perform declared native-client and exact-protocol operations, coordinate with the canonical engine and report typed observations. Consumers can also supply their own clients, workloads and interventions. |
| Multi-backend execution | Lightweight programmable simulation for fast development and CI, and genuine real-Kafka execution capabilities where broker fidelity matters. Backend support is capability-driven, not assumed to be interchangeable. |
| Evidence-based correctness | Canonical verdicts supported by attributable client observations, actual fault application, protocol evidence and independent backend state witnesses. Results explain failures and distinguish unsupported, invalid, inconclusive or infrastructure-related outcomes according to their defined contracts. |

## Consumer experience

The intended workflows are:

- **Reuse:** Select a catalogue scenario, configure its supported parameters and target, execute it through a reusable adapter, and inspect its verdict and evidence.
- **Test an implementation:** Connect a client, proxy or application under test to a controlled Kafka environment, execute the actual workload through that implementation, and judge its behavior against reusable expectations.
- **Compose:** Extend a generic experiment with application-specific actions and assertions at explicit synchronization points without reproducing its Kafka orchestration or correctness logic.
- **Author:** Define new experiments using coherent domain abstractions for topology, workload, faults, synchronization and evidence; validate them before execution and reuse them across compatible consumers and backends.

Routine use must not require understanding the backend wire protocol, writing a scenario interpreter, implementing generic Kafka oracles or managing internal sidecar lifecycle. Advanced consumers must retain explicit control when their experiments require it. Managed and externally controlled execution are complementary access modes over the same semantics.

For example, testing idempotent Produce recovery after an applied write whose response is lost should require selecting or authoring the experiment and binding the implementation under test. KESTREL should coordinate the workload and fault, establish that the response was actually suppressed, correlate retry identity, independently verify durable state and report whether the expected recovery and absence of forbidden effects were demonstrated.

## Ownership and architectural destination

KESTREL owns reusable Kafka behavioral specifications, orchestration, portable workload and fault semantics, capability negotiation, generic client-operation adapters, typed receipt admission, independent witnesses, correctness oracles and execution outcomes.

One canonical Java-owned domain and execution model governs both public consumer APIs. Transport-specific decoding, native client I/O and backend mechanics belong at their respective boundaries. Neither API nor a consumer adapter owns a parallel scenario engine or independently reimplements generic verdict logic.

Equivalent API semantics do not require duplicating every native client implementation in every language. Prefer reusable execution capabilities and justified specialization. Use native client behavior when the experiment requires it and exact-wire operations when protocol precision requires them; neither is automatically a substitute for the other. Select adapter architecture on semantic fidelity, usability and maintainability, not on language symmetry or raw operation counts.

Backend independence means explicit support contracts and faithful execution, not forced uniformity. Unsupported behavior must be refused; ambiguous or incomplete evidence must not produce an unjustified passing verdict.

## Downstream consumers

A substantial downstream consumer (a Kafka proxy with its own protocol test suite) is a reference consumer and proving ground for KESTREL, not its architectural boundary. The framework must be useful to developers with no knowledge of any particular consumer.

Generic Kafka behavior belongs in KESTREL. A consumer retains its product-specific requirements, deployment fixtures, native execution through the proxy, product interventions, routing, caching, Smart Switch, resource invariants and product acceptance gates. For composed experiments, KESTREL establishes the generic Kafka verdict and the consumer independently establishes the product-specific verdict; both must pass.

Migrate reusable behavioral ownership, not tests indiscriminately. Retained product-owned or real-Kafka-specific tests must have justified ownership and preserve their obligations. KESTREL must not import product dependencies or vocabulary, and consumer adapters must not reconstruct generic orchestration by branching on catalogue recipe identities.

## End-state acceptance criteria

The desired state is achieved when:

- Unrelated consumers can discover, install, configure and use KESTREL through documented, executable workflows without bespoke generic testing infrastructure.
- The public APIs are coherent, extensible and semantically equivalent, with explicit lifecycle, concurrency, cancellation, cleanup, error and compatibility contracts.
- Reusable scenarios can be executed faithfully through supported workload adapters or consumer-provided bindings, with precise capability negotiation before provisioning.
- Generic Kafka specifications and verdicts have one authoritative owner; product integrations compose them without unnecessary duplication or weakened coverage.
- Simulation and real-Kafka execution are used according to demonstrated capabilities, with fidelity and conformance claims bounded by actual evidence.
- Positive, negative and forbidden-effect obligations are executable; independent witnesses, causal attribution and complete evidence support every verdict that requires them.
- Distribution, documentation, examples, dependency ergonomics, reproducibility and applicable qualification gates support a trustworthy public release.
- Redundant infrastructure is retired or has a documented necessary purpose; remaining limitations and product-specific obligations are explicit rather than silently waived.

## Decision compass

Optimize for faithful behavior, trustworthy evidence, coherent architecture, consumer usability and maintainability. Preserve accepted semantic contracts; avoid compatibility baggage without a genuine compatibility obligation. Prefer complete consumer capabilities over isolated abstractions and internal milestones.

Catalogue size, supported-action counts, migration counts and code volume are useful measurements, not product goals. A structural admission check is not execution support, and successful compilation is not behavioral qualification. The decisive question is whether KESTREL makes real Kafka behavioral experiments easier to express, faithfully execute, independently verify and reuse.
