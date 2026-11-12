# adapters/grpc

Driven adapter: implements the application's backend ports (`ClusterBackend`, `ClusterSession` and its ports) by calling a backend sidecar over the KESTREL control protocol ([ADR-0010](../../docs/adr/0010-control-protocol.md)). It is the only module allowed to use generated protobuf and gRPC types, and the only place domain types are mapped to and from them (`WireMapper`).

```java
ManagedChannel channel = ...;                       // the caller owns the connection
ClusterBackend backend = GrpcClusterBackend.connect(channel);   // negotiates the protocol version first
try (ClusterSession session = backend.start(spec)) { ... }
```

- Public API: `GrpcClusterBackend`, `GrpcBackendOptions`. Generated classes are in `.wire` and are never exposed.
- Starting and stopping the backend process, port allocation, health checking and distribution are not here (#30, #31).
- Observation grants the backend credit as the subscriber requests events, so flow control is per event over any transport. The Go sidecar runs the same contract suite in `kestrel-tests/kfake-backend`.
- Tests run the backend contract suite through the adapter against `HostedBackend`, a Java host of the protocol that serves any `ClusterBackend` (test code, the reference for the server side). `./gradlew :kestrel-adapters:grpc:test`.
