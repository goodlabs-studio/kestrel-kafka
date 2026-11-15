# ADR-0001: Clean Architecture and the dependency rule

**Status:** Accepted

**Implementation:** Verified. The Gradle module graph follows the rule, and ArchUnit (`ArchitectureRulesTest`, `CoreDependenciesTest`) fails the build on a violation.

## Context

KESTREL's lasting value is its scenario catalog and execution semantics. The simulators that run those scenarios (kfake first, possibly a Java-native engine or real Kafka later) are replaceable. The design has to make replacing them a local change.

## Decision

Use ports and adapters, organised by Clean Architecture's dependency rule: **dependencies point toward the domain and application; infrastructure adapts to the core, never the reverse.**

```text
adapters ─► application ─► domain
backends ─► application (ports) ─► domain
bootstrap ─► application + adapters + backends      (the only module that knows implementations)
scenarios ─► domain + application inbound ports
```

- **`kestrel-domain`** holds the scenario, fault, event, capability and outcome types. It depends on the JDK only.
- **`kestrel-application`** holds the use cases and the ports (`port.in` for driving, `port.out` for driven). It depends on the domain only.
- **Adapters** (gRPC, JUnit 5, CLI, scenario files) and **backends** (kfake sidecar, in-memory stub) implement or call the ports.
- **`kestrel-bootstrap`** is the composition root. Backend discovery (`ServiceLoader`) happens only here. The core defines the `BackendProvider` port and never looks providers up.

The rule is enforced, not conventional:

1. Gradle module dependencies make a forbidden dependency a compile error.
2. ArchUnit rules in `kestrel-tests/architecture` cover package-level constraints Gradle cannot express (for example, `application` must not use `ServiceLoader`; only `adapters.grpc` may touch transport types; no cycles; the core never references kfake or franz-go). They run in `./gradlew build` and in CI.

## Consequences

- A command-line run and a JUnit run execute the same scenario through the same use case.
- The core stays a plain Java library: no Spring, no JUnit, no gRPC.
- Cost: more modules and interfaces than a prototype needs. We accept it because the boundaries are the product.
- The ports are deliberately small and capability-oriented. They grow from executable scenarios, not from a prediction of what Kafka testing will need.
