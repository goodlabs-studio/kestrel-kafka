# ADR-0002: Java core, Go kfake sidecar

**Status:** Accepted

**Implementation:** Implemented. The Java core, the Go sidecar and the gRPC control plane exist (ADR-0010, ADR-0011); the feasibility spike stays isolated from production code (`internal/boundaries`).

## Context

KESTREL's difficulty is orchestrating scenarios, matching protocol conditions, evaluating recovery invariants and producing understandable failures. Targets include Kafka client libraries, Kafka Streams and Flink, which run on the JVM. The initial simulator, kfake, is written in Go.

## Decision

- **Java** for the domain, application layer, assertions and public testing API. Java 17 baseline, set through a single `kestrel.javaRelease` property and a Gradle toolchain rather than the local JDK.
- **Go** for the initial kfake-based backend, run as a **sidecar process**.
- **Protocol Buffers / gRPC** for the control plane between them, introduced in the first vertical slice (see ADR-0003); the schema and the Java adapter are [ADR-0010](0010-control-protocol.md).
- **JUnit 5** is an optional adapter, never a dependency of the core.
- **Distribution and consumption** are decided in [ADR-0008](0008-consumer-api-distribution-release.md): the sidecar ships as versioned, platform-classified artifacts and is launched by a launcher in the backend artifact, with no Go or Docker needed by the consumer.
- No application framework in the core.

## Consequences

**Benefits.** Records and sealed types model scenarios, rules and outcomes well. Tests for JVM applications can run in the same JVM as the application. A future Java-native simulator implements the ports directly with no gRPC hop.

**Costs, to be measured rather than assumed.** Two runtimes. Sidecar process lifecycle, binary packaging and error propagation. JVM and sidecar startup time. The mitigations are that Kafka traffic never goes through gRPC, rules are installed ahead of time and run inside the sidecar, and one sidecar can serve many sessions instead of being restarted per test. Startup overhead should be measured in the first vertical slice and compared with provisioning a real broker.
