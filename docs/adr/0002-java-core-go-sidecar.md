# ADR-0002: Java core, Go kfake sidecar

**Status:** Accepted

**Implementation:** Implemented. The Java core, the Go kfake sidecar (the production backend) and the gRPC control plane exist (ADR-0010, ADR-0011). The original feasibility work (`docs/spikes/kfake-feasibility.md`, `kestrel-backends/kfake/spike`) established that the split was viable; the spike code stays isolated from production code (`internal/boundaries`) and now serves as a canary for kfake behaviour.

## Context

KESTREL's difficulty is orchestrating scenarios, matching protocol conditions, evaluating recovery invariants and producing understandable failures. Targets include Kafka client libraries, Kafka Streams and Flink, which run on the JVM. The initial simulator, kfake, is written in Go.

## Decision

- **Java** for the domain, application layer, assertions and public testing API. Java 17 baseline, set through a single `kestrel.javaRelease` property and a Gradle toolchain rather than the local JDK.
- **Go** for the initial kfake-based backend, run as a **sidecar process**.
- **Protocol Buffers / gRPC** for the control plane between them, the schema and the Java adapter are [ADR-0010](0010-control-protocol.md).
- **JUnit 5** is an optional adapter, never a dependency of the core.
- **Distribution and consumption** are decided in [ADR-0008](0008-consumer-api-distribution-release.md): the sidecar ships as versioned, platform-classified artifacts and is launched by a launcher in the backend artifact, with no Go or Docker needed by the consumer.
- No application framework in the core.

## Consequences

**Benefits.** Records and sealed types model scenarios, rules and outcomes well. Tests for JVM applications can run in the same JVM as the application. A future Java-native simulator implements the ports directly with no gRPC hop.

**Costs, to be measured rather than assumed.** Two runtimes. Sidecar process lifecycle, binary packaging and error propagation. JVM and sidecar startup time. The mitigations are that Kafka traffic never goes through gRPC, rules are installed ahead of time and run inside the sidecar, and one sidecar can serve many sessions instead of being restarted per test. Startup overhead is to be measured and compared with provisioning a real broker.
